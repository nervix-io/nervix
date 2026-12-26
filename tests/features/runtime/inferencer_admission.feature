Feature: Inferencer admission
  Every inferencer runs its model once for each input batch, when the batch is admitted and before
  any route. Every route receives that one result, and a route's FLUSH decides only when the route
  dispatches what it holds.

  # Each tenant posts three one-row batches. The input row carries an 8B tenant string and an 8B
  # feature pair, 16B in all, while the output row carries only an 8B score pair. The later route's
  # 24B limit is therefore reached by three outputs of one branch. Mapping the features to both
  # model inputs makes a one-row run triple them; a run over several rows would add their mean.
  Scenario Outline: Routes with different FLUSH policies receive the result of one model run
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, features <pair_type> );
      CREATE SCHEMA scored ( scores <pair_type> );
      CREATE SCHEMA later_scored ( later_scores <pair_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, features array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored_now SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE RELAY scored_later SCHEMA later_scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-one-run-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER one_run_score FROM features
        USING RESOURCE inference VERSION 1
        FILE 'models/batch_score.onnx' WORKING MEMORY RELEASED
        INPUTS { "features" <tensor_type>[BATCH, 2] = input.features, "mask" <tensor_type>[BATCH, 2] = input.features }
        OUTPUT SCHEMA { "scores" <tensor_type>[BATCH, 2] }
        PARAMETRIZED BY by_tenant
        TO scored_now
          SET scores = scores
          FLUSH IMMEDIATE
        TO scored_later
          SET later_scores = scores
          FLUSH EACH 1h MAX BATCH SIZE 24B;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scored_now_subscription TO scored_now;
      CREATE SUBSCRIPTION scored_later_subscription TO scored_later;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "one_run_score" is saved as placeholder "inferencer_owner"
    When http payload is posted to host "infer-one-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","features":[1.0,10.0]}
      """
    And http payload is posted to host "infer-one-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","features":[100.0,1000.0]}
      """
    And http payload is posted to host "infer-one-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","features":[2.0,20.0]}
      """
    And http payload is posted to host "infer-one-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","features":[200.0,2000.0]}
      """
    And http payload is posted to host "infer-one-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","features":[3.0,30.0]}
      """
    And http payload is posted to host "infer-one-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","features":[300.0,3000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "scores":[3.0,30.0]
      key={"tenant":"acme"} | "scores":[6.0,60.0]
      key={"tenant":"acme"} | "scores":[9.0,90.0]
      key={"tenant":"beta"} | "scores":[300.0,3000.0]
      key={"tenant":"beta"} | "scores":[600.0,6000.0]
      key={"tenant":"beta"} | "scores":[900.0,9000.0]
      key={"tenant":"acme"} | "later_scores":[3.0,30.0]
      key={"tenant":"acme"} | "later_scores":[6.0,60.0]
      key={"tenant":"acme"} | "later_scores":[9.0,90.0]
      key={"tenant":"beta"} | "later_scores":[300.0,3000.0]
      key={"tenant":"beta"} | "later_scores":[600.0,6000.0]
      key={"tenant":"beta"} | "later_scores":[900.0,9000.0]
      """
    And node "{{inferencer_owner}}" observability metric "nervix_batches_total" with labels eventually equals 2
      """
      target_kind="INFERENCER"
      target="one_run_score"
      direction="sent"
      relay="scored_later"
      """

    Examples:
      | cluster_size | pair_type     | tensor_type       |
      | 1            | ARRAY<F32, 2> | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2> | DENSE TENSOR<F32> |

  # The fixture reshapes its one-element score to the size its first feature names, so a first
  # feature of 2 makes the model refuse that row. An invalid amount fails before the model runs.
  Scenario Outline: An inferencer handles each failed input once before either output route
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, id STRING, amount STRING, other F32 );
      CREATE SCHEMA scored ( score <score_type>, destination STRING );
      CREATE SCHEMA rejected ( failed_id STRING, class STRING, operation STRING, handled_by STRING );
      CREATE JAQ JSON CODEC features_codec TO SCHEMA features
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE RELAY audit SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE RELAY rejected SCHEMA rejected PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-row-refusal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER checked FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/checked_running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' <tensor_type>[2] = [PARSE::< F32 >(input.amount), input.other]<extra_input>
        }
        <state>
        OUTPUT SCHEMA { 'score' <tensor_type>[1]<extra_output> }
        PARAMETRIZED BY by_tenant
        ON ANY ERROR SEND TO rejected
          SET failed_id = input.id, class = error.class, operation = error.operation, handled_by = 'inferencer'
        TO scored SET score = score, destination = 'score' FLUSH IMMEDIATE
          ON ANY ERROR SEND TO rejected
            SET failed_id = input.id, class = error.class, operation = error.operation, handled_by = 'score'
        TO audit SET score = score, destination = 'audit' FLUSH IMMEDIATE
          ON ANY ERROR SEND TO rejected
            SET failed_id = input.id, class = error.class, operation = error.operation, handled_by = 'audit';
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scored_subscription TO scored;
      CREATE SUBSCRIPTION audit_subscription TO audit;
      CREATE SUBSCRIPTION rejected_subscription TO rejected;
      START;
      """
    When http payload is posted to host "infer-row-refusal-{{test_id}}.example.com" path "/features"
      """
      [{"tenant":"acme","id":"acme-first","amount":"1","other":10.0},
       {"tenant":"beta","id":"beta-first","amount":"1","other":1000.0},
       {"tenant":"acme","id":"acme-input","amount":"invalid","other":100.0},
       {"tenant":"beta","id":"beta-model","amount":"2","other":2.0},
       {"tenant":"acme","id":"acme-model","amount":"2","other":100.0},
       {"tenant":"beta","id":"beta-input","amount":"invalid","other":2000.0},
       {"tenant":"acme","id":"acme-last","amount":"1","other":30.0},
       {"tenant":"beta","id":"beta-last","amount":"1","other":3000.0}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[11.0] | "destination":"score"
      key={"tenant":"acme"} | "score":[11.0] | "destination":"audit"
      key={"tenant":"acme"} | "score":[<acme_last>] | "destination":"score"
      key={"tenant":"acme"} | "score":[<acme_last>] | "destination":"audit"
      key={"tenant":"beta"} | "score":[1001.0] | "destination":"score"
      key={"tenant":"beta"} | "score":[1001.0] | "destination":"audit"
      key={"tenant":"beta"} | "score":[<beta_last>] | "destination":"score"
      key={"tenant":"beta"} | "score":[<beta_last>] | "destination":"audit"
      key={"tenant":"acme"} | "failed_id":"acme-input" | "class":"evaluation" | "operation":"inferencer" | "handled_by":"inferencer"
      key={"tenant":"acme"} | "failed_id":"acme-model" | "class":"refused" | "operation":"inferencer" | "handled_by":"inferencer"
      key={"tenant":"beta"} | "failed_id":"beta-input" | "class":"evaluation" | "operation":"inferencer" | "handled_by":"inferencer"
      key={"tenant":"beta"} | "failed_id":"beta-model" | "class":"refused" | "operation":"inferencer" | "handled_by":"inferencer"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples: Stateless
      | cluster_size | extra_input                                                              | state | extra_output                       | acme_last | beta_last | tensor_type       | score_type    | state_type    |
      | 1            | , 'state_in' DENSE TENSOR<F32>[2] = [CAST::< F32 >(0), CAST::< F32 >(0)] |       | , 'state_out' DENSE TENSOR<F32>[2] | 31.0      | 3001.0    | DENSE TENSOR<F32> | ARRAY<F32, 1> | ARRAY<F32, 2> |
      | 3            | , 'state_in' DENSE TENSOR<F32>[2] = [CAST::< F32 >(0), CAST::< F32 >(0)] |       | , 'state_out' DENSE TENSOR<F32>[2] | 31.0      | 3001.0    | DENSE TENSOR<F32> | ARRAY<F32, 1> | ARRAY<F32, 2> |

    Examples: Stateful
      | cluster_size | extra_input                                     | state                                                                                                     | extra_output | acme_last | beta_last | tensor_type       | score_type    | state_type    |
      | 1            | , 'state_in' DENSE TENSOR<F32>[2] = state.total | STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] } |              | 42.0      | 4002.0    | DENSE TENSOR<F32> | ARRAY<F32, 1> | ARRAY<F32, 2> |
      | 3            | , 'state_in' DENSE TENSOR<F32>[2] = state.total | STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] } |              | 42.0      | 4002.0    | DENSE TENSOR<F32> | ARRAY<F32, 1> | ARRAY<F32, 2> |

  # The 32B, 56B, 48B, 56B and 32B input rows fill one collected batch. The model adds two
  # vectors. It refuses the group with lengths two and three, and returns a two-step output
  # for the group with two equal lengths. The inferencer declares a one-step output.
  Scenario: A batched inferencer handles refused calls and invalid outputs for the affected rows
    Given a 1 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( id STRING, vector VEC<ARRAY<F32, 2>>, mask VEC<ARRAY<F32, 2>> );
      CREATE SCHEMA scored ( score ARRAY<ARRAY<F32, 2>, 1> );
      CREATE SCHEMA rejected ( failed_id STRING, class STRING, operation STRING, handled_by STRING );
      CREATE JAQ JSON CODEC features_codec TO SCHEMA features
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      CREATE RELAY rejected SCHEMA rejected UNPARAMETRIZED;
      CREATE VHOST edge infer-group-failure-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE INFERENCER scoring FROM features
        COLLECT FOR 1h MAX BATCH SIZE 224B
        USING RESOURCE inference VERSION 1 FILE 'models/dynamic_batch_score.onnx' WORKING MEMORY RETAINED
        INPUTS { 'features' DENSE TENSOR<F32>[BATCH, DYNAMIC, 2] = input.vector,
                 'mask' DENSE TENSOR<F32>[BATCH, DYNAMIC, 2] = input.mask }
        OUTPUT SCHEMA { 'scores' DENSE TENSOR<F32>[BATCH, 1, 2] }
        UNPARAMETRIZED
        ON ANY ERROR SEND TO rejected
          SET failed_id = input.id, class = error.class, operation = error.operation, handled_by = 'inferencer'
        TO scored SET score = scores FLUSH IMMEDIATE
          ON ANY ERROR SEND TO rejected
            SET failed_id = input.id, class = error.class, operation = error.operation, handled_by = 'route';
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scored_subscription TO scored;
      CREATE SUBSCRIPTION rejected_subscription TO rejected;
      START;
      """
    And http payload is posted to host "infer-group-failure-{{test_id}}.example.com" path "/features"
      """
      [{"id":"ok-a","vector":[[1.0,10.0]],"mask":[[100.0,1000.0]]},
       {"id":"bad1","vector":[[1.0,10.0],[2.0,20.0]],"mask":[[1.0,1.0],[2.0,2.0],[3.0,3.0]]},
       {"id":"wide","vector":[[2.0,20.0],[4.0,40.0]],"mask":[[200.0,2000.0],[400.0,4000.0]]},
       {"id":"bad2","vector":[[3.0,30.0],[4.0,40.0]],"mask":[[1.0,1.0],[2.0,2.0],[3.0,3.0]]},
       {"id":"ok-b","vector":[[3.0,30.0]],"mask":[[300.0,3000.0]]}]
      """
    Then within "15s" the relay subscription receives exactly one payload for each fragment set
      """
      "score":[[103.0,1030.0]]
      "score":[[305.0,3050.0]]
      "failed_id":"bad1" | "class":"refused" | "operation":"inferencer" | "handled_by":"inferencer"
      "failed_id":"bad2" | "class":"refused" | "operation":"inferencer" | "handled_by":"inferencer"
      "failed_id":"wide" | "class":"internal" | "operation":"inferencer" | "handled_by":"inferencer"
      """
    And the relay subscription does not receive a payload within "1s"

  Scenario Outline: A model load failure is handled for every input and the next batch retries the load
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( id STRING, vector <vector_type> );
      CREATE SCHEMA scored ( score <score_type> );
      CREATE SCHEMA rejected ( failed_id STRING, class STRING, operation STRING );
      CREATE JAQ JSON CODEC features_codec TO SCHEMA features
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      CREATE RELAY rejected SCHEMA rejected UNPARAMETRIZED;
      CREATE VHOST edge infer-load-failure-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE INFERENCER scoring FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector,
                 'state_in' <tensor_type>[2] = [CAST::< F32 >(0), CAST::< F32 >(0)] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1], 'state_out' <tensor_type>[2] }
        UNPARAMETRIZED
        ON INTERNAL ERROR SEND TO rejected
          SET failed_id = input.id, class = error.class, operation = error.operation
        TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scored_subscription TO scored;
      CREATE SUBSCRIPTION rejected_subscription TO rejected;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "scoring" is saved as placeholder "inferencer_owner"
    When installed model file "models/running_sum.onnx" of resource "inference" version 1 on node "{{inferencer_owner}}" becomes unavailable
    And http payload is posted to host "infer-load-failure-{{test_id}}.example.com" path "/features"
      """
      [{"id":"first","vector":[5.0,6.0]},{"id":"second","vector":[1.0,3.0]}]
      """
    Then within "15s" the relay subscription receives exactly one payload for each fragment set
      """
      "failed_id":"first" | "class":"internal" | "operation":"inferencer"
      "failed_id":"second" | "class":"internal" | "operation":"inferencer"
      """
    When installed model file "models/running_sum.onnx" of resource "inference" version 1 on node "{{inferencer_owner}}" becomes available
    And http payload is posted to host "infer-load-failure-{{test_id}}.example.com" path "/features"
      """
      [{"id":"after-repair","vector":[2.0,8.0]}]
      """
    Then within "15s" the relay subscription receives exactly one payload for each fragment set
      """
      "score":[10.0]
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | tensor_type       | score_type    | vector_type   |
      | 1            | DENSE TENSOR<F32> | ARRAY<F32, 1> | ARRAY<F32, 2> |
      | 3            | DENSE TENSOR<F32> | ARRAY<F32, 1> | ARRAY<F32, 2> |

  # A score of zero makes the route's reciprocal non-finite, which fails that row's construction.
  Scenario Outline: A route failure sends the original input message to the route's error relay
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, id STRING, vector <pair_type> );
      CREATE SCHEMA ratios ( ratio F32 );
      CREATE SCHEMA rejected ( failed_id STRING );
      CREATE JAQ JSON CODEC features_codec TO SCHEMA features
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY ratios SCHEMA ratios PARAMETRIZED BY by_tenant;
      CREATE RELAY rejected SCHEMA rejected PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-route-failure-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER ratio_score FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/simple_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO ratios SET ratio = CAST::< F32 >(1) / dot(score, score) FLUSH IMMEDIATE
          ON ANY ERROR SEND TO rejected SET failed_id = input.id;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION ratios_subscription TO ratios;
      CREATE SUBSCRIPTION rejected_subscription TO rejected;
      START;
      """
    When http payload is posted to host "infer-route-failure-{{test_id}}.example.com" path "/features"
      """
      [{"tenant":"acme","id":"acme-half","vector":[0.5,0.0]},
       {"tenant":"acme","id":"acme-zero","vector":[0.5,1.0]}]
      """
    And http payload is posted to host "infer-route-failure-{{test_id}}.example.com" path "/features"
      """
      [{"tenant":"beta","id":"beta-zero","vector":[1.0,1.75]},
       {"tenant":"beta","id":"beta-quarter","vector":[-0.5,0.0]}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "ratio":4.0
      key={"tenant":"beta"} | "ratio":16.0
      key={"tenant":"acme"} | "failed_id":"acme-zero"
      key={"tenant":"beta"} | "failed_id":"beta-zero"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | pair_type     | tensor_type       |
      | 1            | ARRAY<F32, 2> | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2> | DENSE TENSOR<F32> |

  # Each input row accounts 24B: 8B for the tenant string and 8B for each feature pair. Collection
  # releases a branch's batch at its third row, and the model's batch-wide mean shows that one call
  # covered the whole collected batch.
  Scenario Outline: A BATCH model runs over the batch COLLECT FOR releases
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, features <pair_type>, mask <pair_type> );
      CREATE SCHEMA scored ( scores <pair_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, features array, mask array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-collected-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER collected_score FROM features
        COLLECT FOR 1h MAX BATCH SIZE 72B
        USING RESOURCE inference VERSION 1
        FILE 'models/batch_score.onnx' WORKING MEMORY RELEASED
        INPUTS { "features" <tensor_type>[BATCH, 2] = input.features, "mask" <tensor_type>[BATCH, 2] = input.mask }
        OUTPUT SCHEMA { "scores" <tensor_type>[BATCH, 2] }
        PARAMETRIZED BY by_tenant
        TO scored
          SET scores = scores
          FLUSH IMMEDIATE;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scored_subscription TO scored;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "collected_score" is saved as placeholder "inferencer_owner"
    When http payload is posted to host "infer-collected-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","features":[1.0,10.0],"mask":[100.0,1000.0]}
      """
    And http payload is posted to host "infer-collected-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","features":[100.0,1000.0],"mask":[1.0,10.0]}
      """
    And http payload is posted to host "infer-collected-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","features":[2.0,20.0],"mask":[200.0,2000.0]}
      """
    And http payload is posted to host "infer-collected-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","features":[200.0,2000.0],"mask":[2.0,20.0]}
      """
    And http payload is posted to host "infer-collected-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","features":[3.0,30.0],"mask":[300.0,3000.0]}
      """
    And http payload is posted to host "infer-collected-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","features":[300.0,3000.0],"mask":[3.0,30.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "scores":[103.0,1030.0]
      key={"tenant":"acme"} | "scores":[204.0,2040.0]
      key={"tenant":"acme"} | "scores":[305.0,3050.0]
      key={"tenant":"beta"} | "scores":[301.0,3010.0]
      key={"tenant":"beta"} | "scores":[402.0,4020.0]
      key={"tenant":"beta"} | "scores":[503.0,5030.0]
      """
    And node "{{inferencer_owner}}" observability metric "nervix_batches_total" with labels eventually equals 2
      """
      target_kind="INFERENCER"
      target="collected_score"
      direction="sent"
      relay="scored"
      """

    Examples:
      | cluster_size | pair_type     | tensor_type       |
      | 1            | ARRAY<F32, 2> | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2> | DENSE TENSOR<F32> |
