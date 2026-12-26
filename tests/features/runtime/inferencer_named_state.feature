Feature: Named inferencer state fields

  An inferencer names its carried state with the fields of an internal schema. INITIALIZE gives a
  fresh branch its whole first record, INPUTS reads a field into a model input with `state.<field>`,
  and SAVE declares which model output, with its tensor type, becomes each field's next value.

  @stateful_inferencer_persistence @deloxide_stress_restore @inferencer_named_state
  Scenario Outline: Two branches start from the same nonzero named total and resume their own totals after a restart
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
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-named-{{test_id}}.example.com;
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
          INITIALIZE { total = [CAST::< F32 >(1), CAST::< F32 >(10)] }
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
    # Both branches start from the total [1, 10]; each call adds its features and scores the sum.
    When http payload is posted to node "node-1" with host "infer-named-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-named-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    And http payload is posted to node "node-1" with host "infer-named-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[2.0,20.0]}
      """
    And http payload is posted to node "node-1" with host "infer-named-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[200.0,2000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[22.0]
      key={"tenant":"beta"} | "score":[1111.0]
      key={"tenant":"acme"} | "score":[44.0]
      key={"tenant":"beta"} | "score":[3311.0]
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"acme"},"fields":{"total":[4.0,40.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[301.0,3010.0]}}
      """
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
    And http payload is posted to node "node-1" with host "infer-named-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[3.0,30.0]}
      """
    And http payload is posted to node "node-1" with host "infer-named-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[300.0,3000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[77.0]
      key={"tenant":"beta"} | "score":[6611.0]
      """

    Examples:
      | cluster_size | replica_count | pair_type     | score_type    | integer_pair_type | tensor_type       |
      | 1            | 0             | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 3            | 1             | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |

  @stateful_inferencer @inferencer_named_state
  Scenario Outline: A refused model call keeps every named field of the preceding generation
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( id STRING, vector <pair_type> );
      CREATE SCHEMA scored ( score <score_type>, seen F32 );
      CREATE SCHEMA rejected ( failed_id STRING );
      CREATE SCHEMA paired_state ( total <pair_type>, count F32 );
      CREATE JAQ JSON CODEC features_codec TO SCHEMA features
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      CREATE RELAY rejected SCHEMA rejected UNPARAMETRIZED;
      CREATE VHOST edge infer-paired-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/paired_running_sum.onnx' WORKING MEMORY RETAINED
        INPUTS {
          'features' <tensor_type>[2] = input.vector,
          'carry_total' <tensor_type>[2] = state.total,
          'carry-count' <tensor_type>[] = state.count
        }
        STATE SCHEMA paired_state
          INITIALIZE { total = [CAST::< F32 >(1), CAST::< F32 >(10)], count = ZEROS }
          SAVE {
            total = 'next_total' <tensor_type>[2],
            count = 'next-count' <tensor_type>[]
          }
        OUTPUT SCHEMA { 'score' <tensor_type>[1], 'seen' <tensor_type>[] }
        UNPARAMETRIZED
        ON REFUSED ERROR SEND TO rejected SET failed_id = input.id
        TO scored SET score = score, seen = seen FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scored_subscription TO scored;
      CREATE SUBSCRIPTION rejected_subscription TO rejected;
      START;
      """
    # A first feature of 2 makes the fixture refuse the run after both successors were computed.
    When http payload is posted to host "infer-paired-{{test_id}}.example.com" path "/features"
      """
      [{"id":"first","vector":[1.0,10.0]},
       {"id":"bad","vector":[2.0,100.0]},
       {"id":"last","vector":[1.0,30.0]}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "score":[22.0] | "seen":1.0
      "score":[53.0] | "seen":2.0
      "failed_id":"bad"
      """
    And the relay subscription does not receive a payload within "1s"
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees inferencer "running" section "state" rows matching
      """
      {"branch":null,"fields":{"total":[3.0,50.0],"count":2.0}}
      """

    Examples:
      | cluster_size | pair_type     | score_type    | integer_pair_type | tensor_type       |
      | 1            | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |

  @stateful_inferencer @inferencer_named_state
  Scenario Outline: An incomplete, non-constant or mistyped named state declaration is refused before activation
    Given a 1 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( vector <pair_type> );
      CREATE SCHEMA scored ( score <score_type> );
      CREATE SCHEMA running_state ( total <pair_type> );
      CREATE SCHEMA wide_state ( total <pair_type>, scale F32 );
      CREATE SCHEMA optional_state ( total <pair_type> OPTIONAL );
      CREATE SCHEMA integer_state ( total <integer_pair_type> );
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      """
    When these Plexus commands fail with "<expected_error>"
      """
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' <tensor_type>[2] = input.vector,
          'state_in' <tensor_type>[2] = state.total
        }
        STATE SCHEMA <schema>
          INITIALIZE { <initialize> }
          SAVE { <save> }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        UNPARAMETRIZED TO scored SET score = score FLUSH IMMEDIATE;
      """

    Examples:
      | schema         | initialize                                               | save                                                                               | expected_error                                                                                     | pair_type     | score_type    | integer_pair_type | tensor_type       |
      | wide_state     | total = ZEROS                                            | total = 'state_out' DENSE TENSOR<F32>[2]                                           | INITIALIZE does not set state field 'scale'                                                        | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = ZEROS, total = ZEROS                             | total = 'state_out' DENSE TENSOR<F32>[2]                                           | INITIALIZE sets state field 'total' more than once                                                 | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = ZEROS, other = ZEROS                             | total = 'state_out' DENSE TENSOR<F32>[2]                                           | INITIALIZE sets 'other', which STATE SCHEMA 'running_state' does not declare                       | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = input.vector                                     | total = 'state_out' DENSE TENSOR<F32>[2]                                           | INITIALIZE must be constant and read no fields                                                     | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = [CAST::<F32>(1)]                                 | total = 'state_out' DENSE TENSOR<F32>[2]                                           | INITIALIZE gives state field 'total'                                                               | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = [CAST::<F64>(1.0), CAST::<F64>(2.0)]             | total = 'state_out' DENSE TENSOR<F32>[2]                                           | INITIALIZE gives state field 'total'                                                               | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = [CAST::<F32>(length(uuid_v4())), CAST::<F32>(0)] | total = 'state_out' DENSE TENSOR<F32>[2]                                           | INITIALIZE must be deterministic and side-effect-free                                              | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | wide_state     | total = ZEROS, scale = CAST::<F32>(1)                    | total = 'state_out' DENSE TENSOR<F32>[2]                                           | SAVE does not set state field 'scale'                                                              | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = ZEROS                                            | total = 'state_out' DENSE TENSOR<F32>[2], total = 'state_out' DENSE TENSOR<F32>[2] | SAVE sets state field 'total' more than once                                                       | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = ZEROS                                            | total = 'state_out' DENSE TENSOR<F32>[2], other = 'score' DENSE TENSOR<F32>[1]     | SAVE sets 'other', which STATE SCHEMA 'running_state' does not declare                             | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = ZEROS                                            | total = greatest(score, state_out)                                                 | expected string_literal                                                                            | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = ZEROS                                            | total = CAST::<F32>('state_out')                                                   | expected string_literal                                                                            | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = ZEROS                                            | total = 'missing' DENSE TENSOR<F32>[2]                                             | missing ONNX output tensor 'missing'                                                               | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | running_state  | total = ZEROS                                            | total = 'state_out' DENSE TENSOR<F32>[3]                                           | SAVE declares 'state_out' as DENSE TENSOR<F32>[3], but state field 'total' is DENSE TENSOR<F32>[2] | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | missing_state  | total = ZEROS                                            | total = 'state_out' DENSE TENSOR<F32>[2]                                           | requires missing schema 'missing_state'                                                            | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | optional_state | total = ZEROS                                            | total = 'state_out' DENSE TENSOR<F32>[2]                                           | state field 'total' cannot be OPTIONAL                                                             | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | integer_state  | total = ZEROS                                            | total = 'state_out' DENSE TENSOR<F32>[2]                                           | state field 'total' must be F32 or a fixed-size ARRAY of F32                                       | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |

  @stateful_inferencer @inferencer_named_state
  Scenario Outline: Model inputs read named state fields whole, exactly once and at their exact shape
    Given a 1 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( vector <pair_type> );
      CREATE SCHEMA scored ( score <score_type> );
      CREATE SCHEMA running_state ( total <pair_type> );
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      """
    When these Plexus commands fail with "<expected_error>"
      """
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { <inputs> }
        STATE SCHEMA running_state
          INITIALIZE { total = ZEROS }
          SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { <outputs> }
        UNPARAMETRIZED TO scored SET score = score FLUSH IMMEDIATE;
      """

    Examples:
      | inputs                                                                                               | outputs                                                        | expected_error                                                                                                    | pair_type     | score_type    | integer_pair_type | tensor_type       |
      | 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[3] = state.total        | 'score' DENSE TENSOR<F32>[1]                                   | INPUTS declares 'state_in' as DENSE TENSOR<F32>[3], but state field 'total' is DENSE TENSOR<F32>[2]               | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.other        | 'score' DENSE TENSOR<F32>[1]                                   | INPUTS reads state.other, which STATE SCHEMA 'running_state' does not declare                                     | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = input.vector       | 'score' DENSE TENSOR<F32>[1]                                   | no model input reads state field 'total'                                                                          | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 'features' DENSE TENSOR<F32>[2] = state.total, 'state_in' DENSE TENSOR<F32>[2] = state.total         | 'score' DENSE TENSOR<F32>[1]                                   | more than one model input reads state field 'total'                                                               | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total * 2    | 'score' DENSE TENSOR<F32>[1]                                   | found *                                                                                                           | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = abs(state.total)   | 'score' DENSE TENSOR<F32>[1]                                   | INPUTS 'state_in' reads state.total inside an expression; a model input reads a state field whole, as state.total | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total        | 'score' DENSE TENSOR<F32>[1], 'state_out' DENSE TENSOR<F32>[2] | the model port is declared twice                                                                                  | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 'features' DENSE TENSOR<F32>[BATCH, 2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total | 'score' DENSE TENSOR<F32>[BATCH, 1]                            | BATCH with STATE                                                                                                  | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 'features' DENSE TENSOR<F32>[2] = input.vector, 'missing' DENSE TENSOR<F32>[2] = state.total         | 'score' DENSE TENSOR<F32>[1]                                   | missing ONNX input tensor 'missing'                                                                               | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |

  @stateful_inferencer @inferencer_named_state
  Scenario: An inferencer without a STATE SCHEMA cannot read state
    Given a 1 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( vector ARRAY<F32, 2> );
      CREATE SCHEMA scored ( score ARRAY<F32, 1> );
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      """
    When these Plexus commands fail with "INPUTS reads state.total, but the inferencer declares no STATE SCHEMA"
      """
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' DENSE TENSOR<F32>[2] = input.vector,
          'state_in' DENSE TENSOR<F32>[2] = state.total
        }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1], 'state_out' DENSE TENSOR<F32>[2] }
        UNPARAMETRIZED TO scored SET score = score FLUSH IMMEDIATE;
      """

  @stateful_inferencer @inferencer_named_state
  Scenario: SHOW CREATE and DESCRIBE show the state schema, its initialization, its saved outputs and its port bindings
    Given a 1 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( vector ARRAY<F32, 2> );
      CREATE SCHEMA scored ( score ARRAY<F32, 1>, seen F32 );
      CREATE SCHEMA paired_state ( total ARRAY<F32, 2>, count F32 );
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/paired_running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' DENSE TENSOR<F32>[2] = input.vector,
          'carry_total' DENSE TENSOR<F32>[2] = state.total,
          'carry-count' DENSE TENSOR<F32>[] = state.count
        }
        STATE SCHEMA paired_state
          INITIALIZE { total = [CAST::<F32>(1), CAST::<F32>(10)], count = ZEROS }
          SAVE {
            total = 'next_total' DENSE TENSOR<F32>[2],
            count = 'next-count' DENSE TENSOR<F32>[]
          }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1], 'seen' DENSE TENSOR<F32>[] }
        UNPARAMETRIZED TO scored SET score = score, seen = seen FLUSH IMMEDIATE;
      """
    Then inferencer "running" is recreated from SHOW CREATE as "running_copy" with its state declaration intact
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INFERENCER running;
      """
    Then the last command output contains
      """
      INPUTS {
          'features' DENSE TENSOR<F32>[2] = input.vector,
          'carry_total' DENSE TENSOR<F32>[2] = state.total,
          'carry-count' DENSE TENSOR<F32>[] = state.count
        }
        STATE SCHEMA paired_state
          INITIALIZE {
            total = [CAST::<F32>(1), CAST::<F32>(10)],
            count = ZEROS
          }
          SAVE {
            total = 'next_total' DENSE TENSOR<F32>[2],
            count = 'next-count' DENSE TENSOR<F32>[]
          }
        OUTPUT SCHEMA {
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INFERENCER running;
      """
    Then the last command output contains
      """
      state bytes per branch: 12
      state schema: paired_state
      state field total: ARRAY<F32, 2>, initialized to [CAST::<F32>(1), CAST::<F32>(10)], read by 'carry_total', saved from 'next_total'
      state field count: F32, initialized to ZEROS, read by 'carry-count', saved from 'next-count'
      """

  @stateful_inferencer @inferencer_named_state
  Scenario Outline: The state schema is a dependency that changes only together with its inferencer
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( vector <pair_type> );
      CREATE SCHEMA scored ( score <score_type> );
      CREATE SCHEMA running_state ( total <pair_type> );
      CREATE JAQ JSON CODEC features_codec TO SCHEMA features
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      CREATE VHOST edge infer-schema-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' <tensor_type>[2] = input.vector,
          'state_in' <tensor_type>[2] = state.total
        }
        STATE SCHEMA running_state
          INITIALIZE { total = [CAST::< F32 >(1), CAST::< F32 >(10)] }
          SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        UNPARAMETRIZED TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      """
    And http payload is posted to host "infer-schema-{{test_id}}.example.com" path "/features"
      """
      [{"vector":[1.0,10.0]}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "score":[22.0]
      """
    When these Plexus commands fail with "running_state"
      """
      DROP SCHEMA running_state;
      """
    And these Plexus commands fail with "INITIALIZE does not set state field 'scale'"
      """
      ALTER SCHEMA running_state ADD FIELD scale F32;
      """
    When this Plexus command request is executed on the leader node
      """
      BEGIN;
      ALTER SCHEMA running_state RENAME FIELD total TO sum;
      DROP INFERENCER running;
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' <tensor_type>[2] = input.vector,
          'state_in' <tensor_type>[2] = state.sum
        }
        STATE SCHEMA running_state
          INITIALIZE { sum = [CAST::< F32 >(5), CAST::< F32 >(50)] }
          SAVE { sum = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        UNPARAMETRIZED TO scored SET score = score FLUSH IMMEDIATE;
      COMMIT;
      """
    # The refused commands above ran on their own sessions, so the scores are subscribed to again.
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores_after TO scored;
      """
    # The renamed field is a new state identity, so the next call starts from the new INITIALIZE.
    And http payload is posted to host "infer-schema-{{test_id}}.example.com" path "/features"
      """
      [{"vector":[1.0,10.0]}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "score":[66.0]
      """

    Examples:
      | cluster_size | pair_type     | score_type    | integer_pair_type | tensor_type       |
      | 1            | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2> | ARRAY<F32, 1> | ARRAY<I64, 2>     | DENSE TENSOR<F32> |
