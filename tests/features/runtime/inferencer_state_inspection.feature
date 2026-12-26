Feature: Bounded typed inferencer state inspection

  @inferencer_state_inspection @deloxide_stress
  Scenario Outline: Stateful inference publishes typed named-field inspection pages
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, hint STRING <input_sensitivity>, vector <input_type> );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, hint string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING <branch_sensitivity> );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-lifecycle-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores_before TO scored;
      START;
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW INFERENCER running STATE state FORMAT JSON;
      """
    Then the last processor state counts 0 rows in 0 branches
    And every node eventually reports held memory "state" between 0 and 0 bytes
    When http payload is posted to node "node-1" with host "infer-lifecycle-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","hint":"confidential","vector":[1.0,10.0]}
      """
    Then within "30s" client "reader" observes a new publication of inferencer "running" for tenant "acme"
    When http payload is posted to node "node-1" with host "infer-lifecycle-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","hint":"confidential","vector":[100.0,1000.0]}
      """
    Then within "30s" client "reader" observes a new publication of inferencer "running" for tenant "beta"
    When http payload is posted to node "node-1" with host "infer-lifecycle-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","hint":"confidential","vector":[2.0,20.0]}
      """
    Then within "30s" client "reader" observes a new publication of inferencer "running" for tenant "acme"
    When http payload is posted to node "node-1" with host "infer-lifecycle-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","hint":"confidential","vector":[200.0,2000.0]}
      """
    Then within "30s" client "reader" observes a new publication of inferencer "running" for tenant "beta"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"<first_branch>"} | "score":[11.0]
      key={"tenant":"<second_branch>"} | "score":[1100.0]
      key={"tenant":"<first_branch>"} | "score":[33.0]
      key={"tenant":"<second_branch>"} | "score":[3300.0]
      """
    When client "reader" executes these Plexus commands
      """
      SHOW INFERENCER running STATE state FORMAT JSON;
      """
    Then the last processor state counts 2 rows in 2 branches
    And the last inference headers identify each returned tensor publication
    And the last processor state section "state" rows match
      """
      {"branch":{"tenant":"<first_branch>"},"fields":{"total":<first_values>}}
      {"branch":{"tenant":"<second_branch>"},"fields":{"total":<second_values>}}
      """
    And the last inspection JSON is the complete typed envelope
    And the last state page reports 16 private state bytes and 0 shared input bytes

    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INFERENCER running;
      """
    Then the last command output contains
      """
      private state bytes: 16
      """

    And client "reader" reads inferencer "running" state one row per page with unchanged complete counts
    When inspection client "reader" connects away from the last relay owner when possible
    And client "reader" executes these Plexus commands
      """
      SHOW INFERENCER running STATE state WHERE branch.tenant = 'beta' LIMIT 1 FORMAT JSON;
      """
    Then the last processor state counts 1 rows in 1 branches
    And the typed inspection used its unit owner and a remote page when the cluster permits it
    And the last processor state section "state" rows match
      """
      {"branch":{"tenant":"<second_branch>"},"fields":{"total":<second_values>}}
      """
    When client "reader" saves a one row page of inferencer "running" state
    And http payload is posted to node "node-1" with host "infer-lifecycle-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","hint":"confidential","vector":[3.0,30.0]}
      """
    Then within "30s" client "reader" observes a new publication of inferencer "running" for tenant "acme"
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "score":[66.0]
      """
    # The saved page returned the branch of acme, so the read goes on with the branch of beta though
    # the state of acme changed meanwhile.
    When client "reader" resumes the saved inferencer "running" state page
    Then the last processor state section "state" rows match
      """
      {"branch":{"tenant":"<second_branch>"},"fields":{"total":<second_values>}}
      """
    When client "reader" submits this Plexus command request
      """
      SHOW INFERENCER absent STATE state FORMAT JSON;
      """
    Then the typed inspection refuses the read with "unknown_entity"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "state" between 0 and 0 bytes

    Examples:
      | cluster_size | replica_count | input_type    | output_type   | tensor_type       | input_sensitivity | branch_sensitivity | first_branch | second_branch | first_values | second_values  | state_type    |
      | 1            | 0             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |                   |                    | acme         | beta          | [3.0,30.0]   | [300.0,3000.0] | ARRAY<F32, 2> |
      | 3            | 1             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |                   |                    | acme         | beta          | [3.0,30.0]   | [300.0,3000.0] | ARRAY<F32, 2> |
      | 1            | 0             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | SENSITIVE         |                    | acme         | beta          | "<masked>"   | "<masked>"     | ARRAY<F32, 2> |
      | 3            | 1             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | SENSITIVE         |                    | acme         | beta          | "<masked>"   | "<masked>"     | ARRAY<F32, 2> |
      | 1            | 0             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |                   | SENSITIVE          | <masked>     | <masked>      | "<masked>"   | "<masked>"     | ARRAY<F32, 2> |
      | 3            | 1             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |                   | SENSITIVE          | <masked>     | <masked>      | "<masked>"   | "<masked>"     | ARRAY<F32, 2> |

  @inferencer_state_inspection @deloxide_stress
  Scenario Outline: An inferencer read the bulk memory cannot hold in one page pages through every tensor
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <vector_type> );
      CREATE SCHEMA scored ( score <vector_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge paged-inferencer-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER wide FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/wide_running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[1] = input.vector, 'state_in' <tensor_type>[65536] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[65536] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And http payload is posted to node "node-1" with host "paged-inferencer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"tenant-1","vector":[1.0]}
      """
    And http payload is posted to node "node-1" with host "paged-inferencer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"tenant-2","vector":[2.0]}
      """
    And http payload is posted to node "node-1" with host "paged-inferencer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"tenant-3","vector":[3.0]}
      """
    And http payload is posted to node "node-1" with host "paged-inferencer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"tenant-4","vector":[4.0]}
      """
    And http payload is posted to node "node-1" with host "paged-inferencer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"tenant-5","vector":[5.0]}
      """
    And http payload is posted to node "node-1" with host "paged-inferencer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"tenant-6","vector":[6.0]}
      """
    Then within "30s" a client of every node sees inferencer "wide" hold 6 rows
    # The owner's six 256 KiB state records and one borrowed branch publication fit in 3 MiB
    # with their headers and runs. Remote reads also set aside their bodies.
    When bulk memory on every node keeps only "3145728" bytes free
    Then the owner reads inferencer "wide" state in one page with every row once
    And a client of every node reads inferencer "wide" state at the default limit with every row once
    When bulk memory on every node is released
    # The six records alone occupy 1.5 MiB. The owner also needs room for its current publication and
    # page metadata, so no page of it holds them all, for a reader on its own node or elsewhere.
    And bulk memory on the owner of the last read processor keeps only "1572864" bytes free
    Then a client of every node reads inferencer "wide" state at the default limit with every row once from more than one page of its owner
    When bulk memory on every node is released
    Then within "30s" every node reserves only the bulk memory the scenario holds

    Examples:
      | cluster_size | vector_type   | tensor_type       | state_type        |
      | 1            | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 65536> |
      | 3            | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 65536> |
