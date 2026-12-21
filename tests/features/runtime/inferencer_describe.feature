Feature: Inferencer configuration and state summaries

  @inferencer_describe
  Scenario Outline: Inferencers describe their pinned declarations while stopped and register zero state metrics at startup
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the active domain is saved as placeholder "active_domain"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( vector <input_type>, mask <input_type> );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE '<model_file>' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[<input_axes>] = input.vector <extra_input> }
        <state_clause>
        OUTPUT SCHEMA { '<output_tensor>' <tensor_type>[<output_axes>] }
        UNPARAMETRIZED TO scored SET score = <output_tensor> FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INFERENCER scoring;
      """
    Then the last command output contains
      """
      inferencer: scoring
      resource: inference@1
      file: <model_file>
      working memory: released
      execution: <execution_mode>
      state bytes per branch: <state_bytes>
      """
    And the last command output contains
      """
      INPUTS
      """
    And the last command output contains
      """
      OUTPUT SCHEMA
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "scoring" is saved as placeholder "inference_owner"
    And node "{{inference_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_inferencer_state_bytes{"
    And node "{{inference_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_inferencer_snapshot_failures_total{"
    And node "{{inference_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_inferencer_restored_branches_total{"
    And node "{{inference_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_inferencer_reset_branches_total{"
    And node "{{inference_owner}}" observability metric "nervix_inferencer_state_bytes" with labels eventually equals 0
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    And node "{{inference_owner}}" observability metric "nervix_inferencer_snapshot_failures_total" with labels eventually equals 0
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    And node "{{inference_owner}}" observability metric "nervix_inferencer_restored_branches_total" with labels eventually equals 0
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    And node "{{inference_owner}}" observability metric "nervix_inferencer_reset_branches_total" with labels eventually equals 0
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INFERENCER scoring;
      """
    Then the last command output contains
      """
      branches: 0
      """
    And the last command output contains
      """
      state bytes: 0
      """

    Examples:
      | cluster_size | model_file               | state_clause                                                                                              | state_bytes | tensor_type       | input_type    | output_type   | input_axes | output_axes | output_tensor | extra_input                                       | execution_mode | state_type    |
      | 1            | models/simple_score.onnx |                                                                                                           | 0           | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | 2          | 1           | score         |                                                   | per message    | ARRAY<F32, 2> |
      | 3            | models/simple_score.onnx |                                                                                                           | 0           | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | 2          | 1           | score         |                                                   | per message    | ARRAY<F32, 2> |
      | 1            | models/running_sum.onnx  | STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] } | 8           | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | 2          | 1           | score         | , 'state_in' DENSE TENSOR<F32>[2] = state.total   | per message    | ARRAY<F32, 2> |
      | 3            | models/running_sum.onnx  | STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] } | 8           | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | 2          | 1           | score         | , 'state_in' DENSE TENSOR<F32>[2] = state.total   | per message    | ARRAY<F32, 2> |
      | 1            | models/batch_score.onnx  |                                                                                                           | 0           | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 2> | BATCH, 2   | BATCH, 2    | scores        | , 'mask' DENSE TENSOR<F32>[BATCH, 2] = input.mask | batched        | ARRAY<F32, 2> |
      | 3            | models/batch_score.onnx  |                                                                                                           | 0           | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 2> | BATCH, 2   | BATCH, 2    | scores        | , 'mask' DENSE TENSOR<F32>[BATCH, 2] = input.mask | batched        | ARRAY<F32, 2> |

  @inferencer_describe @inferencer_working_memory
  Scenario Outline: An inferencer states its working memory, which SHOW CREATE renders, DESCRIBE reports and every model run keeps
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA matrices ( matrix <matrix_type> );
      CREATE SCHEMA transformed_matrices ( transformed <matrix_type> );
      CREATE WIRE JSON SCHEMA matrices_wire MODE STRICT ( matrix array );
      CREATE WIRE JSON CODEC matrices_codec FROM WIRE SCHEMA matrices_wire TO SCHEMA matrices;
      CREATE RELAY matrices SCHEMA matrices UNPARAMETRIZED;
      CREATE RELAY transformed_matrices SCHEMA transformed_matrices UNPARAMETRIZED;
      CREATE VHOST edge infer-memory-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/matrix';
      CREATE HTTP ENDPOINT INGESTOR matrix_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING matrices_codec
        TO matrices
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE INFERENCER transform_matrix FROM matrices
        USING RESOURCE inference VERSION 1
        FILE 'models/matrix_identity.onnx'
        WORKING MEMORY <policy>
        INPUTS { "matrix" <tensor_type>[2, 3] = input.matrix }
        OUTPUT SCHEMA { "transformed" <tensor_type>[2, 3] }
        UNPARAMETRIZED
        TO transformed_matrices
        SET transformed = transformed
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INFERENCER transform_matrix;
      """
    Then the last command output contains
      """
      WORKING MEMORY <policy>
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INFERENCER transform_matrix;
      """
    Then the last command output contains
      """
      working memory: <reported>
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION transformed_matrices_subscription TO transformed_matrices;
      START;
      """
    And http payload is posted to host "infer-memory-{{test_id}}.example.com" path "/matrix"
      """
      {"matrix":[[1.0,2.0,3.0],[4.0,5.0,6.0]]}
      """
    And http payload is posted to host "infer-memory-{{test_id}}.example.com" path "/matrix"
      """
      {"matrix":[[7.0,8.0,9.0],[10.0,11.0,12.0]]}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"transformed":[[1.0,2.0,3.0],[4.0,5.0,6.0]]}
      {"transformed":[[7.0,8.0,9.0],[10.0,11.0,12.0]]}
      """

    Examples:
      | cluster_size | policy   | reported | matrix_type      | tensor_type       |
      | 1            | RELEASED | released | ARRAY<F32, 2, 3> | DENSE TENSOR<F32> |
      | 1            | RETAINED | retained | ARRAY<F32, 2, 3> | DENSE TENSOR<F32> |
      | 3            | RELEASED | released | ARRAY<F32, 2, 3> | DENSE TENSOR<F32> |
      | 3            | RETAINED | retained | ARRAY<F32, 2, 3> | DENSE TENSOR<F32> |

  @inferencer_describe @inferencer_working_memory
  Scenario Outline: An inferencer that does not state its working memory is refused
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA matrices ( matrix <matrix_type> );
      CREATE SCHEMA transformed_matrices ( transformed <matrix_type> );
      CREATE RELAY matrices SCHEMA matrices UNPARAMETRIZED;
      CREATE RELAY transformed_matrices SCHEMA transformed_matrices UNPARAMETRIZED;
      """
    When these Plexus commands fail with "expected WORKING MEMORY, found INPUTS"
      """
      CREATE INFERENCER transform_matrix FROM matrices
        USING RESOURCE inference VERSION 1
        FILE 'models/matrix_identity.onnx'
        INPUTS { "matrix" <tensor_type>[2, 3] = input.matrix }
        OUTPUT SCHEMA { "transformed" <tensor_type>[2, 3] }
        UNPARAMETRIZED
        TO transformed_matrices
        SET transformed = transformed
        FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size | matrix_type      | tensor_type       |
      | 1            | ARRAY<F32, 2, 3> | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2, 3> | DENSE TENSOR<F32> |

  @inferencer_describe @stateful_inferencer_persistence @deloxide_stress_restore
  Scenario Outline: Every node reads state counts and progress while interleaved branches keep their values private
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the active domain is saved as placeholder "active_domain"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <input_type> );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-describe-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "scoring" is saved as placeholder "inference_owner"
    And node "{{inference_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_inferencer_state_bytes{"
    And node "{{inference_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_inferencer_restored_branches_total{"
    And node "{{inference_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_inferencer_reset_branches_total{"
    Then node "{{inference_owner}}" observability metric "nervix_inferencer_state_bytes" with labels eventually equals 0
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    When http payload is posted to node "node-1" with host "infer-describe-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"private_acme","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-describe-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"private_beta","vector":[100.0,1000.0]}
      """
    And http payload is posted to node "node-1" with host "infer-describe-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"private_acme","vector":[2.0,20.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"private_acme"} | "score":[11.0]
      key={"tenant":"private_beta"} | "score":[1100.0]
      key={"tenant":"private_acme"} | "score":[33.0]
      """
    And within "60s" every node describes inferencer "scoring" with 2 branches and 16 state bytes and <replica_count> replicas
    And the inferencer summary reports published and persisted revisions
    And the last command output contains
      """
      owner: {{inference_owner}}
      replicas: <described_replicas>
      """
    And the last command output does not contain
      """
      private_acme
      """
    And the last command output does not contain
      """
      private_beta
      """
    And node "{{inference_owner}}" observability metric "nervix_inferencer_state_bytes" with labels eventually equals 16
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    And node "{{inference_owner}}" observability metric "nervix_inferencer_snapshot_failures_total" with labels eventually equals 0
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    And node "{{inference_owner}}" observability metric "nervix_inferencer_reset_branches_total" with labels eventually equals 2
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    And node "{{inference_owner}}" observability metric "nervix_inferencer_restored_branches_total" with labels eventually equals 0
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    When these Plexus commands are executed on the leader node
      """
      DELETE SUBSCRIPTION scores;
      STOP;
      START;
      CREATE SUBSCRIPTION scores_after TO scored;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "scoring" is saved as placeholder "inference_owner"
    When http payload is posted to node "node-1" with host "infer-describe-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"private_acme","vector":[3.0,30.0]}
      """
    And http payload is posted to node "node-1" with host "infer-describe-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"private_beta","vector":[200.0,2000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"private_acme"} | "score":[66.0]
      key={"tenant":"private_beta"} | "score":[3300.0]
      """
    And within "60s" every node describes inferencer "scoring" with 2 branches and 16 state bytes and <replica_count> replicas
    And node "{{inference_owner}}" observability metric "nervix_inferencer_restored_branches_total" with labels eventually equals 2
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    And node "{{inference_owner}}" observability metric "nervix_inferencer_reset_branches_total" with labels eventually equals 0
      """
      domain="{{active_domain}}"
      target="scoring"
      """

    Examples:
      | cluster_size | replica_count | described_replicas | tensor_type       | input_type    | output_type   | state_type    |
      | 1            | 0             | -                  | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<F32, 2> |
      | 3            | 1             | node-              | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<F32, 2> |

  @inferencer_describe
  Scenario Outline: A partitioned inferencer labels each unit's summary with its partition, as every DESCRIBE does
    # With PARTITIONS 2 the tenant eta lands in partition 0 and acme in partition 1, as
    # relay_partitions.feature documents, so each unit holds one branch of its own.
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <input_type> );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-unit-labels-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      """
    And http payload is posted to node "node-1" with host "infer-unit-labels-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-unit-labels-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[100.0,1000.0]}
      """
    And http payload is posted to node "node-1" with host "infer-unit-labels-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[2.0,20.0]}
      """
    And http payload is posted to node "node-1" with host "infer-unit-labels-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[200.0,2000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"eta"} | "score":[11.0]
      key={"tenant":"acme"} | "score":[1100.0]
      key={"tenant":"eta"} | "score":[33.0]
      key={"tenant":"acme"} | "score":[3300.0]
      """
    And within "60s" DESCRIBE INFERENCER "scoring" on the leader node contains
      """
      partition 0 branches: 1
      partition 0 state bytes: 8
      """
    And within "60s" DESCRIBE INFERENCER "scoring" on the leader node contains
      """
      partition 1 branches: 1
      partition 1 state bytes: 8
      """
    And the last command output contains
      """
      partition 0 replicas: -
      partition 0 branches: 1
      """
    And the last command output contains
      """
      partition 1 replicas: -
      partition 1 branches: 1
      """
    And the last command output does not contain
      """
      Partition(
      """

    Examples:
      | cluster_size | tensor_type       | input_type    | output_type   | state_type    |
      | 1            | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<F32, 2> |
      | 3            | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<F32, 2> |

  @inferencer_describe
  Scenario: An inferencer whose unit owner stopped describes every other unit and the typed refusal of that unit
    # The sticky scheduler spreads the two partitions over two owners. DESCRIBE reads the schedule
    # once when it starts, right after the stop, and its request to the stopped owner ends when
    # failure detection judges that owner gone. A 30s node unavailability timeout keeps failover
    # from moving the unit long after that read, so the schedule it reads names the stopped owner.
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector ARRAY<F32, 2> );
      CREATE SCHEMA scored ( score ARRAY<F32, 1> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-owner-stopped-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total ARRAY<F32, 2> );
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
        PARAMETRIZED BY by_tenant TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the current leader node is saved as placeholder "leader"
    And the last cluster status lists 2 partitions of inferencer "scoring" on 2 distinct owners
    And a partition owner of inferencer "scoring" other than placeholder "leader" is saved as placeholder "stopped_owner"
    And the partition of inferencer "scoring" owned by placeholder "stopped_owner" is saved as placeholder "stopped_partition"
    And the partition of inferencer "scoring" not owned by placeholder "stopped_owner" is saved as placeholder "answering_partition"
    When http payload is posted to node "{{leader}}" with host "infer-owner-stopped-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[1.0,10.0]}
      """
    And http payload is posted to node "{{leader}}" with host "infer-owner-stopped-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[100.0,1000.0]}
      """
    And http payload is posted to node "{{leader}}" with host "infer-owner-stopped-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[2.0,20.0]}
      """
    And http payload is posted to node "{{leader}}" with host "infer-owner-stopped-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[200.0,2000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"eta"} | "score":[11.0]
      key={"tenant":"acme"} | "score":[1100.0]
      key={"tenant":"eta"} | "score":[33.0]
      key={"tenant":"acme"} | "score":[3300.0]
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 30s;
      """
    And node "{{stopped_owner}}" is stopped
    Then within "60s" DESCRIBE INFERENCER "scoring" on the leader node contains
      """
      partition {{stopped_partition}} branches: unavailable (owner_unavailable)
      partition {{stopped_partition}} state bytes: unavailable (owner_unavailable)
      partition {{stopped_partition}} private state bytes: unavailable (owner_unavailable)
      partition {{stopped_partition}} sessions: unavailable (owner_unavailable)
      partition {{stopped_partition}} session bytes: unavailable (owner_unavailable)
      partition {{stopped_partition}} model bytes: unavailable (owner_unavailable)
      partition {{stopped_partition}} run bytes: unavailable (owner_unavailable)
      partition {{stopped_partition}} published revision: unavailable (owner_unavailable)
      partition {{stopped_partition}} persisted revision: unavailable (owner_unavailable)
      """
    And the last command output contains
      """
      partition {{stopped_partition}} owner: {{stopped_owner}}
      """
    And the last command output contains
      """
      partition {{answering_partition}} branches: 1
      partition {{answering_partition}} state bytes: 8
      partition {{answering_partition}} private state bytes: 8
      """

  @inferencer_describe
  Scenario: An inferencer placed on no node writes a dash for its owner and its replicas
    # With both live nodes cordoned, no node can host the inferencer once its owner stops, so the
    # schedule places it on none, as backup_owners.feature's deduplicator.
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "survivor"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( vector ARRAY<F32, 2> );
      CREATE SCHEMA scored ( score ARRAY<F32, 1> );
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/simple_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
        UNPARAMETRIZED TO scored SET score = score FLUSH IMMEDIATE;
      RELOCATE INFERENCER scoring ONTO NODE {{owner}} IGNORE PREFERENCES;
      START;
      DESCRIBE INFERENCER scoring;
      """
    Then the last command output contains
      """
      owner: {{owner}}
      replicas: -
      """
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{survivor}};
      """
    And node "{{owner}}" is stopped
    Then within "60s" node "{{leader}}" eventually reports status containing "raft member '{{owner}}' is marked unavailable"
    And within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=inferencer name=scoring owner=- replicas=-"
    And within "60s" DESCRIBE INFERENCER "scoring" on the leader node contains
      """
      owner: -
      replicas: -
      branches: unavailable (owner_unavailable)
      state bytes: unavailable (owner_unavailable)
      private state bytes: unavailable (owner_unavailable)
      sessions: unavailable (owner_unavailable)
      session bytes: unavailable (owner_unavailable)
      model bytes: unavailable (owner_unavailable)
      run bytes: unavailable (owner_unavailable)
      published revision: unavailable (owner_unavailable)
      persisted revision: unavailable (owner_unavailable)
      """

  @inferencer_describe @inferencer_session_memory
  Scenario Outline: The branches of an inferencer on one server share one loaded model, which the server counts once beside each branch's session
    # The model holds a 4 MiB table, which ONNX Runtime neither packs nor counts in its own
    # statistics, and one run computes a 4 MiB matrix. Each branch runs a session of its own, but
    # every session of the model on a server takes its weights from one loaded copy: two branches
    # hold the table once. A session that retains its working memory keeps the matrix's room too,
    # with the session. The third tenant's branch takes the place of the one that was idle longest,
    # so there are still two sessions and still one model. A stop releases the sessions and the
    # model with them.
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model" with "models/table_score.onnx" copied from fixture "table_score.onnx"
    And the active domain is saved as placeholder "active_domain"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <input_type> );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-sessions-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/table_score.onnx' WORKING MEMORY <working_memory>
        INPUTS { 'features' <tensor_type>[2] = input.vector }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "scoring" is saved as placeholder "inference_owner"
    And within "60s" every node describes inferencer "scoring" with 0 sessions holding from 0 to 0 bytes
    And within "60s" every node describes inferencer "scoring" with a model holding from 0 to 0 bytes
    And node "{{inference_owner}}" eventually reports held memory "models" between 0 and 0 bytes
    When http payload is posted to node "node-1" with host "infer-sessions-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-sessions-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    And http payload is posted to node "node-1" with host "infer-sessions-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[2.0,20.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[22.0]
      key={"tenant":"beta"} | "score":[2200.0]
      key={"tenant":"acme"} | "score":[44.0]
      """
    And within "60s" every node describes inferencer "scoring" with 2 sessions holding from <least_bytes> to <most_bytes> bytes
    And within "60s" every node describes inferencer "scoring" with a model holding from 4194304 to 5242880 bytes
    And node "{{inference_owner}}" eventually reports held memory "models" between 4194304 and 5242880 bytes
    And node "{{inference_owner}}" eventually reports held memory "sessions" between <least_bytes> and <most_bytes> bytes
    And node "node-1" eventually describes node "{{inference_owner}}" holding "models" between 4194304 and 5242880 bytes
    And node "node-1" eventually shows node "{{inference_owner}}" holding "models" between 4194304 and 5242880 bytes
    And node "{{inference_owner}}" observability metric "nervix_inferencer_sessions" with labels eventually equals 2
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    When http payload is posted to node "node-1" with host "infer-sessions-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"gamma","vector":[3.0,30.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"gamma"} | "score":[66.0]
      """
    And within "60s" every node describes inferencer "scoring" with 2 sessions holding from <least_bytes> to <most_bytes> bytes
    And within "60s" every node describes inferencer "scoring" with a model holding from 4194304 to 5242880 bytes
    And node "{{inference_owner}}" eventually reports held memory "models" between 4194304 and 5242880 bytes
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then node "{{inference_owner}}" observability metric "nervix_inferencer_session_bytes" with labels is eventually absent
      """
      domain="{{active_domain}}"
      target="scoring"
      """
    And node "{{inference_owner}}" eventually reports held memory "models" between 0 and 0 bytes
    And node "{{inference_owner}}" eventually reports held memory "sessions" between 0 and 0 bytes

    Examples:
      | cluster_size | working_memory | least_bytes | most_bytes | tensor_type       | input_type    | output_type   |
      | 1            | RELEASED       | 0           | 1048576    | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> |
      | 1            | RETAINED       | 8388608     | 33554432   | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> |
      | 3            | RELEASED       | 0           | 1048576    | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> |
      | 3            | RETAINED       | 8388608     | 33554432   | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> |

  @inferencer_describe @inferencer_session_memory
  Scenario Outline: Branches of a stateful inferencer on one server share its model, and each carries its own state until it ends
    # The running sum carries two F32 values for each branch, eight bytes. Both branches run on the
    # model's one loaded copy and each keeps its own state. The third tenant's branch takes the place
    # of the one that was idle longest, and that branch's state goes with it.
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the active domain is saved as placeholder "active_domain"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <input_type> );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-carried-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "scoring" is saved as placeholder "inference_owner"
    When http payload is posted to node "node-1" with host "infer-carried-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-carried-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    And http payload is posted to node "node-1" with host "infer-carried-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[2.0,20.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[11.0]
      key={"tenant":"beta"} | "score":[1100.0]
      key={"tenant":"acme"} | "score":[33.0]
      """
    And within "60s" every node describes inferencer "scoring" with 2 branches and 16 state bytes and <replica_count> replicas
    And within "60s" every node describes inferencer "scoring" with 2 sessions holding from 0 to 1048576 bytes
    And within "60s" every node describes inferencer "scoring" with a model holding from 1 to 1048576 bytes
    And node "{{inference_owner}}" eventually reports held memory "models" between 1 and 1048576 bytes
    When http payload is posted to node "node-1" with host "infer-carried-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"gamma","vector":[3.0,30.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"gamma"} | "score":[33.0]
      """
    And within "60s" every node describes inferencer "scoring" with 2 branches and 16 state bytes and <replica_count> replicas
    And within "60s" every node describes inferencer "scoring" with 2 sessions holding from 0 to 1048576 bytes
    And within "60s" every node describes inferencer "scoring" with a model holding from 1 to 1048576 bytes
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then node "{{inference_owner}}" eventually reports held memory "models" between 0 and 0 bytes
    And node "{{inference_owner}}" eventually reports held memory "sessions" between 0 and 0 bytes

    Examples:
      | cluster_size | replica_count | tensor_type       | input_type    | output_type   | state_type    |
      | 1            | 0             | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<F32, 2> |
      | 3            | 1             | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<F32, 2> |

  @inferencer_describe @inferencer_session_memory
  Scenario Outline: Two inferencers that use the same model on one server share it, and each keeps its own sessions
    # Both inferencers pin the same file of the same resource version. With the other servers
    # cordoned, both run on node-1, where every branch of both takes its weights from one loaded
    # copy of the 4 MiB table.
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model" with "models/table_score.onnx" copied from fixture "table_score.onnx"
    And the leader node is configured with these Plexus commands
      """
      <cordons>
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <input_type> );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 4 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE RELAY scored_again SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-shared-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/table_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant TO scored SET score = score FLUSH IMMEDIATE;
      CREATE INFERENCER scoring_again FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/table_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant TO scored_again SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored_again;
      START;
      """
    And http payload is posted to node "node-1" with host "infer-shared-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-shared-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[22.0]
      key={"tenant":"beta"} | "score":[2200.0]
      """
    And within "60s" every node describes inferencer "scoring" with 2 sessions holding from 0 to 1048576 bytes
    And within "60s" every node describes inferencer "scoring" with a model holding from 4194304 to 5242880 bytes
    And within "60s" every node describes inferencer "scoring_again" with 2 sessions holding from 0 to 1048576 bytes
    And within "60s" every node describes inferencer "scoring_again" with a model holding from 4194304 to 5242880 bytes
    And node "node-1" eventually reports held memory "models" between 4194304 and 5242880 bytes

    Examples:
      | cluster_size | cordons                                 | tensor_type       | input_type    | output_type   |
      | 1            |                                         | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> |
      | 3            | CORDON NODE node-2; CORDON NODE node-3; | DENSE TENSOR<F32> | ARRAY<F32, 2> | ARRAY<F32, 1> |

  @inferencer_describe @inferencer_session_memory
  Scenario: An inferencer moved to another server loads its model there and leaves none on the server it left
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model" with "models/table_score.onnx" copied from fixture "table_score.onnx"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector ARRAY<F32, 2> );
      CREATE SCHEMA scored ( score ARRAY<F32, 1> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-moved-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/table_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
        PARAMETRIZED BY by_tenant TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "scoring" is saved as placeholder "former_owner"
    And a node other than placeholder "former_owner" is saved as placeholder "new_owner"
    When http payload is posted to node "node-1" with host "infer-moved-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-moved-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[22.0]
      key={"tenant":"beta"} | "score":[2200.0]
      """
    And node "{{former_owner}}" eventually reports held memory "models" between 4194304 and 5242880 bytes
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INFERENCER scoring ONTO NODE {{new_owner}} IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node '{{new_owner}}'
      """
    When http payload is posted to node "node-1" with host "infer-moved-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[2.0,20.0]}
      """
    And http payload is posted to node "node-1" with host "infer-moved-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[200.0,1000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[44.0]
      key={"tenant":"beta"} | "score":[2400.0]
      """
    And within "60s" every node describes inferencer "scoring" with 2 sessions holding from 0 to 1048576 bytes
    And within "60s" every node describes inferencer "scoring" with a model holding from 4194304 to 5242880 bytes
    And node "{{new_owner}}" eventually reports held memory "models" between 4194304 and 5242880 bytes
    And node "{{former_owner}}" eventually reports held memory "models" between 0 and 0 bytes
    And node "{{former_owner}}" eventually reports held memory "sessions" between 0 and 0 bytes
