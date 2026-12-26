@state_table_inspection
Feature: State tables with WHERE filtering across all stateful kinds

  Scenario Outline: All six stateful kinds read each table by name and filter on partition, branch and state across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA event ( tenant STRING, txn_id I64, latency I64, vector <input_type> );
      CREATE SCHEMA payment ( tenant STRING, txn_id I64, amount I64 );
      CREATE SCHEMA paid ( tenant STRING, txn_id I64, amount I64 );
      CREATE SCHEMA summary ( samples I64, total I64 );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA held_order ( txn_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, latency integer, vector array );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, txn_id integer, amount integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY paid_orders SCHEMA paid PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-tables-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payment_ingestor FROM payment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE REORDERER held_events FROM incoming
        BY SCHEMA held_order INHERIT txn_id
        MAX TIME 10m PARAMETRIZED BY by_tenant
        TO ordered_events INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE CORRELATOR match_orders
        LEFT FROM incoming
        RIGHT FROM payments
        CORRELATE BY SCHEMA dedup_key LEFT INHERIT txn_id RIGHT INHERIT txn_id
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO paid_orders SET tenant = left.tenant, txn_id = left.txn_id, amount = right.amount
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR latency_windows FROM incoming
        WIDTH 10 MESSAGES 1h DURATION STEP 10 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO summaries SET samples = COUNT(input.latency), total = SUM(input.latency);
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER running FROM incoming
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scored_sub TO scored;
      START;
      """
    When http payload is posted to node "node-1" with host "state-tables-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","txn_id":101,"latency":250,"vector":[1.0,2.0]}
      """
    And http payload is posted to node "node-1" with host "state-tables-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","txn_id":202,"latency":1500,"vector":[10.0,20.0]}
      """
    And http payload is posted to node "node-1" with host "state-tables-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","txn_id":103,"latency":1200,"vector":[3.0,4.0]}
      """
    And http payload is posted to node "node-1" with host "state-tables-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","txn_id":999,"amount":42}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "score":[3.0]
      key={"tenant":"beta"} | "score":[30.0]
      key={"tenant":"alpha"} | "score":[10.0]
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" node "node-1" eventually reports materialized state for relay "incoming" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","txn_id":103,"latency":1200,"vector":[3.0,4.0]}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","txn_id":202,"latency":1500,"vector":[10.0,20.0]}}
      """
    And within "30s" client "reader" sees deduplicator "seen_txns" hold 3 rows
    And within "30s" client "reader" sees reorderer "held_events" hold 3 rows
    And within "30s" client "reader" sees correlator "match_orders" hold 4 rows
    And within "30s" client "reader" sees window "latency_windows" hold 3 rows
    And within "30s" client "reader" sees inferencer "running" hold 2 rows
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY incoming MATERIALIZED STATE record WHERE state.txn_id = 103 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "record"
      /rows = 1
      """
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY incoming MATERIALIZED STATE record WHERE branch.tenant = 'beta' FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "record"
      /rows = 1
      """
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 202 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 1
      """
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys WHERE branch.tenant = 'alpha' AND state.txn_id > 101 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 1
      """
    When client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending WHERE state.latency > 1000 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "pending"
      /rows = 2
      """
    When client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending WHERE ordering_key.txn_id = 101 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "pending"
      /rows = 1
      """
    When client "reader" executes these Plexus commands
      """
      SHOW CORRELATOR match_orders STATE left WHERE branch.tenant = 'alpha' FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "left"
      /rows = 2
      """
    When client "reader" executes these Plexus commands
      """
      SHOW CORRELATOR match_orders STATE right WHERE state.amount = 42 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "right"
      /rows = 1
      """
    When client "reader" executes these Plexus commands
      """
      SHOW WINDOW PROCESSOR latency_windows STATE rows WHERE state.latency > 1000 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "rows"
      /rows = 2
      """
    When client "reader" executes these Plexus commands
      """
      SHOW WINDOW PROCESSOR latency_windows STATE header WHERE state.rows = 2 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "header"
      /rows = 1
      """
    When client "reader" executes these Plexus commands
      """
      SHOW WINDOW PROCESSOR latency_windows STATE accumulators WHERE branch.tenant = 'alpha' FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "accumulators"
      /rows = 2
      """
    When client "reader" executes these Plexus commands
      """
      SHOW INFERENCER running STATE header WHERE branch.tenant = 'beta' FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "header"
      /rows = 1
      """
    When client "reader" executes these Plexus commands
      """
      SHOW INFERENCER running STATE state WHERE branch.tenant = 'alpha' AND max(state.total) = 6.0 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "state"
      /rows = 1
      """
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys WHERE partition = 0 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      """
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys WHERE partition = 1 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      """

    Examples:
      | cluster_size | input_type    | output_type   | tensor_type       | state_type    |
      | 1            | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |
      | 3            | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |

  Scenario Outline: Sensitive filtering keeps returned cells redacted and unparametrized or invalid table/column/FOR reads are refused on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA secret_event ( tenant STRING SENSITIVE, secret STRING SENSITIVE, seq I64 );
      CREATE WIRE JSON SCHEMA secret_wire MODE STRICT ( tenant string, secret string, seq integer );
      CREATE WIRE JSON CODEC secret_codec FROM WIRE SCHEMA secret_wire TO SCHEMA secret_event;
      CREATE SCHEMA tenant_key ( tenant STRING SENSITIVE );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA secret_event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY root_events SCHEMA secret_event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge state-table-refusals-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT root_ingress ON edge PATH '/root';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING secret_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR root_ingestor FROM root_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING secret_codec
        TO root_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to node "node-1" with host "state-table-refusals-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"secret-alpha","secret":"alpha-token","seq":10}
      """
    And http payload is posted to node "node-1" with host "state-table-refusals-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"secret-beta","secret":"beta-token","seq":20}
      """
    And http payload is posted to node "node-1" with host "state-table-refusals-{{test_id}}.example.com" path "/root"
      """
      {"tenant":"root-only","secret":"root-token","seq":30}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":10}}
      {"branch":{"tenant":"\u003cmasked\u003e"},"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":20}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "root_events" containing
      """
      {"branch":null,"fields":{"tenant":"\u003cmasked\u003e","secret":"\u003cmasked\u003e","seq":30}}
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record WHERE branch.tenant = 'secret-beta' AND state.secret = 'beta-token' FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "record"
      /rows = 1
      """
    And the last command output does not contain
      """
      secret-beta
      """
    And the last command output does not contain
      """
      beta-token
      """
    And the last command output contains
      """
      "type": "redacted"
      """
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY root_events MATERIALIZED STATE record WHERE state.seq = 30 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "record"
      /rows = 1
      """
    And the last command output does not contain
      """
      "scope": "partition"
      """
    And the last command output does not contain
      """
      "scope": "branch"
      """
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY root_events MATERIALIZED STATE record WHERE partition = 0 FORMAT JSON;
      """
    Then the typed inspection refuses the read with "invalid_condition"
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY root_events MATERIALIZED STATE record WHERE branch.tenant = 'root-only' FORMAT JSON;
      """
    Then the typed inspection refuses the read with "invalid_condition"
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY events MATERIALIZED STATE bogus FORMAT JSON;
      """
    Then the typed inspection refuses the read with "unknown_table"
    And the last command error contains
      """
      record
      """
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY events MATERIALIZED STATE record WHERE state.missing = 1 FORMAT JSON;
      """
    Then the typed inspection refuses the read with "unknown_column"
    And the last command error contains
      """
      seq
      """
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY events MATERIALIZED STATE FOR ALL BRANCHES FORMAT JSON;
      """
    Then the last command error contains
      """
      parse error
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: WHERE partition = k and fixed branch equality reach only the target partition owner when another partition owner is down
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge state-table-direct-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY events PARTITION 0 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY events PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-1" with host "state-table-direct-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","seq":1}
      """
    And http payload is posted to node "node-1" with host "state-table-direct-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "state-table-direct-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":3}
      """
    And http payload is posted to node "node-1" with host "state-table-direct-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"delta","seq":4}
      """
    Then within "30s" a client of every node sees relay "events" hold 4 materialized rows
    Given client "reader" is connected to node "node-1"
    When node "node-2" is stopped
    And client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record WHERE partition = 0 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "record"
      """
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY events MATERIALIZED STATE record FORMAT JSON;
      """
    Then the typed inspection refuses the read with "owner_unavailable"
