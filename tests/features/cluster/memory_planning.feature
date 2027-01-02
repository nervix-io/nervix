@memory_planning
Feature: Nervix plans memory for every graph node before it runs
  Before a graph node has seen a record, Nervix works out the most it can hold: the limits its
  statement declares, times the branches it can serve. An operator can also write down what one
  running copy is expected to use, and Nervix then plans with that figure. COMMIT names every graph
  node whose figure does not fit on its server, and still succeeds. None of it reserves memory.

  # A route sends at 1 MiB and runs once for each of up to 2,000 tenants, so its rows can take 2,000
  # MiB. The relay it writes keeps one of those batches for each tenant, another 2,000 MiB. The
  # server has 1 GiB of room.
  Scenario Outline: COMMIT warns when the most a graph node can hold does not fit on <cluster_size> nodes
    Given every node starts with execution-data-memory-bytes = 1GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE SCHEMA notification ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 2000 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY first_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge plan-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress
        MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_tenant
            SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE SCHEMA first_seen_key ( seq I64 );
      CREATE DEDUPLICATOR first_seen
        FROM notifications
        DEDUPLICATE ON SCHEMA first_seen_key INHERIT seq MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO first_notifications
          INHERIT ALL
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the last command output contains
      """
      warning: the memory planned for this change does not fit
        server node-1: planned at least 4000MiB, room 1GiB limited by data, short by at least 2976MiB
          deduplicator first_seen: at least 2000MiB, the most it can hold
          relay first_notifications: 2000MiB, the most it can hold
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The deduplicator is expected to use 2 MiB for each tenant, and up to 2,000 tenants can live. Each
  # partition plans for its share of them, so all of them together come to 4,000 MiB whatever their
  # number is. A junction outside every branch runs once, and a relay without a request keeps the
  # most it can hold.
  Scenario Outline: A memory request is multiplied by the share of the branches each of <partitions> partitions has on <cluster_size> nodes
    Given every node starts with execution-data-memory-bytes = 8GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE SCHEMA notification ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS <partitions> MAX BRANCHES 2000 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY first_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY every_notification SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY audited SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge shares-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress
        MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_tenant
            SET tenant = message.tenant
          FLUSH EACH 100ms MAX BATCH SIZE 1KiB
        TO every_notification
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1KiB;
      CREATE SCHEMA first_seen_key ( seq I64 );
      CREATE DEDUPLICATOR first_seen
        FROM notifications
        DEDUPLICATE ON SCHEMA first_seen_key INHERIT seq MAX TIME 10m
        PARAMETRIZED BY by_tenant
        MEMORY REQUEST 2MiB
        TO first_notifications
          INHERIT ALL
          FLUSH EACH 100ms MAX BATCH SIZE 1KiB;
      CREATE JUNCTION audit
        FROM every_notification
        UNPARAMETRIZED
        MEMORY REQUEST 3MiB
        TO audited
          INHERIT ALL
          FLUSH EACH 100ms MAX BATCH SIZE 1KiB;
      DESCRIBE TRANSACTION;
      """
    Then the last command output contains
      """
      deduplicator first_seen: planned 4000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant
          the most it can hold: at least 2000KiB
          for each branch of by_tenant, remembered keys: no size limit
          for each branch of by_tenant, output to first_notifications: 1KiB
          partitions 0-<last_partition>: <share> branches of by_tenant each, planned <planned_each> each, on node-
      """
    And the last command output contains
      """
      junction audit: planned 3MiB, by MEMORY REQUEST 3MiB
          the most it can hold: 1KiB
          once, output to audited: 1KiB
          its one unit: planned 3MiB, on node-
      """
    And the last command output contains
      """
      relay audited: planned 1KiB, the most it can hold
          once, 1 batch for its consumers: 1KiB
          its one unit: planned 1KiB, on node-
      """
    And the last inspection plans memory where
      """
      /nodes/0/plan/node = {"kind": "Deduplicator", "identifier": "first_seen"}
      /nodes/0/plan/basis = "Request"
      /nodes/0/plan/request = 2097152
      /nodes/0/plan/planned = {"bytes": 4194304000, "at_least": false}
      /nodes/0/plan/maximum = {"bytes": 2048000, "at_least": true}
      /nodes/0/plan/units/Scheduled/runs/0/branches = {"by_tenant": <share>}
      /nodes/0/plan/units/Scheduled/runs/0/planned_for_each = {"bytes": <planned_bytes_each>, "at_least": false}
      /nodes/0/plan/units/Scheduled/runs/0/unplaced = 0
      """
    When client "operator" executes these Plexus commands
      """
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the last command carries no memory warnings
    # The domain is stopped: the plan stands, and no branch exists.
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
      deduplicator first_seen: planned 4000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant
          the most it can hold: at least 2000KiB
          for each branch of by_tenant, remembered keys: no size limit
          for each branch of by_tenant, output to first_notifications: 1KiB
          partitions 0-<last_partition>: <share> branches of by_tenant each, planned <planned_each> each, on node-
      """
    And the last command output contains
      """
      live branches of by_tenant: none while the domain is stopped, MAX BRANCHES 2000
      """
    And cluster observability metric "nervix_graph_node_planned_memory_bytes" with labels eventually totals 4194304000
      """
      domain="{{domain}}"
      kind="deduplicator"
      node="first_seen"
      memory_class="host"
      basis="request"
      coverage="complete"
      """
    And cluster observability metric "nervix_graph_node_planned_memory_bytes" with labels eventually totals <planned_bytes_each>
      """
      domain="{{domain}}"
      node="first_seen"
      partition="0"
      """
    And cluster observability metric "nervix_graph_node_planned_branches" with labels eventually totals <share>
      """
      domain="{{domain}}"
      node="first_seen"
      parametrizer="by_tenant"
      partition="0"
      """
    And cluster observability metric "nervix_graph_node_maximum_memory_bytes" with labels eventually totals 2048000
      """
      domain="{{domain}}"
      node="first_seen"
      coverage="partial"
      """
    And cluster observability metric "nervix_graph_node_memory_request_bytes" with labels eventually totals 3145728
      """
      domain="{{domain}}"
      kind="junction"
      node="audit"
      """
    And cluster observability metric "nervix_graph_node_planned_memory_bytes" with labels eventually totals 1024
      """
      domain="{{domain}}"
      kind="relay"
      node="audited"
      basis="maximum"
      coverage="complete"
      """
    And cluster observability metric "nervix_graph_node_memory_request_bytes" with labels eventually totals 0
      """
      domain="{{domain}}"
      node="audited"
      """
    # Three tenants live. The plan stays what it was, and what lives is counted beside it.
    When client "operator" executes these Plexus commands
      """
      START;
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "shares-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "shares-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "shares-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    Then within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
      live branches of by_tenant: 3, MAX BRANCHES 2000
      """
    And the last command output contains
      """
        deduplicator first_seen: planned 4000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant
      """
    And the last command output contains
      """
        server node-1: all domains hold
      """
    And cluster observability metric "nervix_graph_node_planned_memory_bytes" with labels eventually totals 4194304000
      """
      domain="{{domain}}"
      node="first_seen"
      """

    Examples:
      | cluster_size | reader | partitions | last_partition | share | planned_each | planned_bytes_each |
      | 1            | node-1 | 2          | 1              | 1000  | 2000MiB      | 2097152000         |
      | 3            | node-3 | 2          | 1              | 1000  | 2000MiB      | 2097152000         |
      | 1            | node-1 | 4          | 3              | 500   | 1000MiB      | 1048576000         |
      | 3            | node-3 | 4          | 3              | 500   | 1000MiB      | 1048576000         |

  # Every graph node of the first change fits only because a server has exactly that much room. What
  # an earlier change placed counts by what it holds now, which is nothing here, so the second change
  # finds the whole room again and is one byte too large for it.
  Scenario Outline: A figure that takes all the room fits, and one byte more does not on <cluster_size> nodes
    Given every node starts with execution-data-memory-bytes = 1GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( tenant STRING, seq I64 );
      """
    And the active domain is "{{domain}}"
    And client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      CREATE RELAY exact SCHEMA notification UNPARAMETRIZED MEMORY REQUEST 1GiB;
      """
    Then the last command carries no memory warnings
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE RELAY beyond SCHEMA notification UNPARAMETRIZED MEMORY REQUEST 1073741825B;
      CREATE PLACEMENT first_server FOR beyond REQUIRE NODES WHERE node.name = 'node-1';
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the typed memory warnings are
      """
      node-1: planned 1073741825, room 1073741824, short by 1
      node-1: relay beyond: units 1, 1073741825 by request
      """
    And the last command output contains
      """
      warning: the memory planned for this change does not fit
        server node-1: planned 1024.01MiB, room 1GiB limited by data, short by 1B
          relay beyond: 1024.01MiB, by its MEMORY REQUEST
      """
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
      relay beyond: planned 1024.01MiB, by MEMORY REQUEST 1073741825B
          the most it can hold: 0B
          once, 1 batch for its consumers: 0B
          its one unit: planned 1024.01MiB, on node-1
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  # One graph with a node of every kind that runs. Up to 100 tenants live over 4 partitions, so a
  # node divided by them serves 25 tenants in each. The endpoint's ingestor and the hash map run on
  # every server.
  Scenario Outline: Every kind of graph node is planned by what its statement lets it hold on <cluster_size> nodes
    Given every node starts with execution-data-memory-bytes = 32GiB
    And the server of node "node-1" has 64GiB of RAM with 48GiB available
    And the server of node "node-2" has 64GiB of RAM with 48GiB available
    And the server of node "node-3" has 64GiB of RAM with 48GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And node "node-1" has resource directory "lookup_dir" containing
      """
      {
        "names.jsonl": "{\"tenant\":\"acme\",\"id\":1,\"amount\":1}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE model;
      UPLOAD RESOURCE model VERSION '{{onnx_model}}';
      CREATE RESOURCE guest;
      UPLOAD RESOURCE guest VERSION '{{wasm_processor}}';
      CREATE RESOURCE bundle;
      UPLOAD RESOURCE bundle VERSION '{{lookup_dir}}';
      """
    Given client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE SCHEMA orders ( tenant STRING, id I64, amount I64 );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, id integer, amount integer );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA orders;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA order_key ( id I64 );
      CREATE SCHEMA features ( tenant STRING, vector <pair_type> );
      CREATE SCHEMA scores ( score <score_type> );
      CREATE SCHEMA running ( total <pair_type> );
      CREATE SCHEMA metric ( value I32 );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 100 EVICT LRU;
      CREATE PARAMETRIZER by_order SCHEMA order_key TTL 5m MAX BRANCHES 50 EVICT LRU;
      CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant CAPACITY 8
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY every_order SCHEMA orders UNPARAMETRIZED;
      CREATE RELAY joined SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY failed SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY unsent SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY fresh SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY paired SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY totals SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY sampled SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY vectors SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scores PARAMETRIZED BY by_tenant;
      CREATE RELAY raw_values SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY even_values SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY regrouped SCHEMA orders PARAMETRIZED BY by_order;
      CREATE HASH MAP names KEY tenant FROM RESOURCE bundle VERSION 1 PATH 'names.jsonl'
        DECODE USING order_codec;
      CREATE VHOST edge kinds-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH EACH 1s MAX BATCH SIZE 1MiB
        TO every_order INHERIT ALL UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 5MiB;
      CREATE JUNCTION forward FROM incoming COLLECT FOR 100ms MAX BATCH SIZE 2MiB
        PARAMETRIZED BY by_tenant
        TO joined INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE JUNCTION enrich FROM joined PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE incoming REQUIRED WAIT
        TO enriched INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB
          ON ANY ERROR SEND TO failed
            SET tenant = input.tenant, id = input.id, amount = input.amount;
      CREATE DEDUPLICATOR first_seen FROM incoming DEDUPLICATE ON SCHEMA order_key INHERIT id
        MAX TIME 10m PARAMETRIZED BY by_tenant
        TO fresh INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE REORDERER release FROM incoming BY SCHEMA order_key INHERIT id MAX TIME 10s
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE CORRELATOR pairs LEFT FROM incoming COLLECT FOR 100ms MAX BATCH SIZE 2MiB
        RIGHT FROM fresh COLLECT FOR 100ms MAX BATCH SIZE 3MiB
        CORRELATE BY SCHEMA order_key LEFT INHERIT id RIGHT INHERIT id MATCH EARLIEST MAX TIME 1m
        ON CORRELATION TIMEOUT DROP, DROP PARAMETRIZED BY by_tenant
        TO paired SET tenant = left.tenant, id = left.id, amount = right.amount
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR summed FROM incoming WIDTH 3 MESSAGES STEP 3 MESSAGES
        MAX STATE SIZE 3MiB PARAMETRIZED BY by_tenant
        TO totals SET tenant = FIRST(input.tenant), id = FIRST(input.id),
          amount = FIRST(input.amount);
      CREATE WASM PROCESSOR even FROM raw_values
        USING RESOURCE guest VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 PARAMETRIZED BY by_tenant
        TO even_values SET value = value;
      CREATE INFERENCER scoring FROM vectors
        USING RESOURCE model VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector,
          'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running INITIALIZE { total = ZEROS }
          SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] } PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE GENERATOR sampler USING MATERIALIZED STATE incoming EACH 1s PARAMETRIZED BY by_tenant
        TO sampled SET tenant = relay_state.incoming.tenant, id = relay_state.incoming.id,
          amount = relay_state.incoming.amount FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE REINGESTOR regroup FROM incoming COLLECT FOR 100ms MAX BATCH SIZE 2MiB
        TO regrouped INHERIT ALL PARAMETRIZED BY by_order SET id = message.id
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9' };
      CREATE KAFKA TOPIC EMITTER sender FROM incoming COLLECT FOR 100ms MAX BATCH SIZE 2MiB
        TO broker TOPIC 'orders' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 10MiB
        ON ANY ERROR SEND TO unsent
          SET tenant = input.tenant, id = input.id, amount = input.amount;
      CREATE KAFKA TOPIC EMITTER shared FROM incoming COLLECT FOR 100ms MAX BATCH SIZE 2MiB
        INSTANCES 3
        TO broker TOPIC 'orders' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 10MiB;
      DESCRIBE TRANSACTION;
      """
    Then the last command output contains
      """
      relay incoming: planned at least 800MiB, the most it can hold
          for each branch of by_tenant, 8 batches for its consumers: 8MiB
          for each branch of by_tenant, newest row: no size limit
          partitions 0-3: 25 branches of by_tenant each, planned at least 200MiB each, on node-
      """
    And the last command output contains
      """
      ingestor intake: planned <planned_intake>, the most it can hold
          <everywhere>, input kept while paused: 4MiB
          for each branch of by_tenant, output to incoming: 1MiB
          <everywhere>, output to every_order: 5MiB
          its one unit: 100 branches of by_tenant, planned 109MiB, on <every_server>
      """
    And the last command output contains
      """
      hash map names: planned at least 0B, the most it can hold
          <everywhere>, rows: no size limit
          its one unit: planned at least 0B, on <every_server>
      """
    And the last command output contains
      """
      junction forward: planned 300MiB, the most it can hold
          for each branch of by_tenant, input collected from incoming: 2MiB
          for each branch of by_tenant, output to joined: 1MiB
          partitions 0-3: 25 branches of by_tenant each, planned 75MiB each, on node-
      """
    # Once a branch parks a batch waiting for required state, it stops reading further input, so it
    # holds at most one batch from joined (1MiB). What the arms of a route send gathers until the
    # route flushes.
    And the last command output contains
      """
      junction enrich: planned 300MiB, the most it can hold
          for each branch of by_tenant, input waiting for required state: 1MiB
          for each branch of by_tenant, output to enriched: 1MiB
          for each branch of by_tenant, error records for failed: 1MiB
          partitions 0-3: 25 branches of by_tenant each, planned 75MiB each, on node-
      """
    And the last command output contains
      """
      deduplicator first_seen: planned at least 100MiB, the most it can hold
          for each branch of by_tenant, remembered keys: no size limit
          for each branch of by_tenant, output to fresh: 1MiB
          partitions 0-3: 25 branches of by_tenant each, planned at least 25MiB each, on node-
      """
    And the last command output contains
      """
      reorderer release: planned at least 100MiB, the most it can hold
          for each branch of by_tenant, ordering keys: no size limit
          for each branch of by_tenant, output to ordered: 1MiB
          partitions 0-3: 25 branches of by_tenant each, planned at least 25MiB each, on node-
      """
    And the last command output contains
      """
      correlator pairs: planned at least 600MiB, the most it can hold
          for each branch of by_tenant, input collected from incoming: 2MiB
          for each branch of by_tenant, input collected from fresh: 3MiB
          for each branch of by_tenant, records waiting for a match: no size limit
          for each branch of by_tenant, output to paired: 1MiB
          partitions 0-3: 25 branches of by_tenant each, planned at least 150MiB each, on node-
      """
    And the last command output contains
      """
      window processor summed: planned 300MiB, the most it can hold
          for each branch of by_tenant, window state: 3MiB
          partitions 0-3: 25 branches of by_tenant each, planned 75MiB each, on node-
      """
    And the last command output contains
      """
      wasm processor even: planned at least 18.75GiB, the most it can hold
          for each branch of by_tenant, input the guest has not decided: no size limit
          for each branch of by_tenant, guest memory: 64MiB
          for each branch of by_tenant, guest tables with 4096 elements: 32KiB
          for each branch of by_tenant, 2 saves of guest state: 128MiB
          partitions 0-3: 25 branches of by_tenant each, planned at least 4800.78MiB each, on node-
      """
    And the last command output contains
      """
      inferencer scoring: planned 100.01MiB, the most it can hold
          for each branch of by_tenant, carried state: 8B
          for each branch of by_tenant, output to scored: 1MiB
          partitions 0-3: 25 branches of by_tenant each, planned 25.01MiB each, on node-
      """
    And the last command output contains
      """
      generator sampler: planned 100MiB, the most it can hold
          for each branch of by_tenant, output to sampled: 1MiB
          partitions 0-3: 25 branches of by_tenant each, planned 25MiB each, on node-
      """
    And the last command output contains
      """
      reingestor regroup: planned 102MiB, the most it can hold
          once, input collected from incoming: 2MiB
          for each branch of by_order, output to regrouped in 2 buffers: 2MiB
          its one unit: 50 branches of by_order, planned 102MiB, on node-
      """
    And the last command output contains
      """
      emitter sender: planned 1022MiB, the most it can hold
          once, input collected from incoming: 2MiB
          once, records before they are sent: 10MiB
          once, rows kept for its error arms: 10MiB
          for each branch of by_tenant, error records for unsent: 10MiB
          its one unit: 100 branches of by_tenant, planned 1022MiB, on node-
      """
    # Three instances share the four partitions of the relay out between them, and each of them
    # collects every partition it reads apart from the others.
    And the last command output contains
      """
      emitter shared: planned 38MiB, the most it can hold
          for each partition of by_tenant, input collected from incoming: 2MiB
          for each unit, records before they are sent: 10MiB
          instance 0: 2 partitions of by_tenant, planned 14MiB, on node-
      """
    And the last command output contains
      """
          instances 1-2: 1 partition of by_tenant each, planned 12MiB each, on node-
      """
    # A window can write batches of any size, so the relay it fills has no limit either.
    And the last command output contains
      """
      relay totals: planned at least 0B, the most it can hold
          for each branch of by_tenant, 1 batch for its consumers: no size limit, because window processor summed can write batches of any size
      """
    When client "operator" executes these Plexus commands
      """
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the last command carries no memory warnings
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
        correlator pairs: planned at least 600MiB, the most it can hold
      """

    Examples:
      | cluster_size | reader | everywhere    | every_server           | planned_intake | pair_type     | score_type    | tensor_type       |
      | 1            | node-1 | once          | node-1                 | 109MiB         | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | node-3 | for each unit | node-1, node-2, node-3 | 327MiB         | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |

  # Both junctions read a relay that has to run on node-1, and both are planned with 2,000 MiB, which
  # only node-3 has room for. One figure is what the operator expects, so the junction goes there.
  # The other is only the most it could ever hold. Records would cross the network for a case that
  # may never come, so that junction stays, and COMMIT says where there is room.
  Scenario: A request moves a graph node away from what it reads, and a calculated maximum does not
    Given every node starts with execution-data-memory-bytes = 1GiB
    And node-3 starts with execution-data-memory-bytes = 8GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 2000 EVICT LRU;
      CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE PLACEMENT source_server FOR incoming REQUIRE NODES WHERE node.name = 'node-1';
      """
    And the active domain is "{{domain}}"
    Then within "30s" node "node-1" eventually reports scheduled "relay" "incoming" owner "node-1"
    Given client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE RELAY expected_out SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE JUNCTION expected FROM incoming PARAMETRIZED BY by_tenant MEMORY REQUEST 1MiB
        TO expected_out INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1KiB;
      COMMIT;
      """
    Then the last command carries no memory warnings
    And within "30s" node "node-1" eventually reports scheduled "junction" "expected" owner "node-3"
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE RELAY possible_out SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE JUNCTION possible FROM incoming PARAMETRIZED BY by_tenant
        TO possible_out INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the last command output contains
      """
      junction possible: 2000MiB, the most it can hold; node-3 has room for it
      """
    And within "30s" node "node-1" eventually reports scheduled "junction" "possible" owner "node-1"

  # A statement is accepted before anyone asks the servers for their memory, and COMMIT asks. Only
  # node-3 has room for the junction, but the rule that a later step adds puts it on node-1, as it was
  # accepted. The room still decides where no later step meets what it chose.
  Scenario Outline: What a transaction was accepted with decides before the room of the servers (<rule>)
    Given every node starts with execution-data-memory-bytes = 1GiB
    And node-3 starts with execution-data-memory-bytes = 8GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, id I64 );
      CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
      CREATE PLACEMENT source_server FOR incoming REQUIRE NODES WHERE node.name = 'node-1';
      START;
      """
    And the active domain is "{{domain}}"
    Then within "30s" node "node-1" eventually reports scheduled "relay" "incoming" owner "node-1"
    Given client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE RELAY sent SCHEMA orders UNPARAMETRIZED;
      CREATE JUNCTION forward FROM incoming UNPARAMETRIZED MEMORY REQUEST 2GiB
        TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1KiB;
      CREATE RESOURCE notes;
      <later_statement>
      DESCRIBE TRANSACTION;
      """
    Then the last command output contains
      """
      junction forward: planned 2GiB, by MEMORY REQUEST 2GiB
      """
    When client "operator" executes these Plexus commands
      """
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the last command output contains
      """
          junction forward: 2GiB, by its MEMORY REQUEST
      """
    And within "30s" node "node-1" eventually reports scheduled "junction" "forward" owner "node-1"
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE RELAY sent_apart SCHEMA orders UNPARAMETRIZED;
      CREATE JUNCTION apart FROM incoming UNPARAMETRIZED MEMORY REQUEST 2GiB
        TO sent_apart INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1KiB;
      CREATE RESOURCE terms;
      CREATE RELAY later SCHEMA orders UNPARAMETRIZED;
      COMMIT;
      """
    Then the last command carries no memory warnings
    And within "30s" node "node-1" eventually reports scheduled "junction" "apart" owner "node-3"

    Examples:
      | rule               | later_statement                                                              |
      | REQUIRE COLOCATION | CREATE PLACEMENT together FROM incoming TO forward REQUIRE COLOCATION;       |
      | REQUIRE NODES      | CREATE PLACEMENT vault FOR forward REQUIRE NODES WHERE node.name = 'node-1'; |

  # The rule admits no server, so the relay waits and holds nothing. Dropping the rule gives it one,
  # and it is planned there like a relay that the change adds.
  Scenario Outline: Dropping the rule that a graph node waited for warns about the memory it then needs on <cluster_size> nodes
    Given every node starts with execution-data-memory-bytes = 1GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, id I64 );
      CREATE PLACEMENT eu_only DOMAIN WIDE REQUIRE NODES WHERE tag('zone') = 'eu';
      CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED MEMORY REQUEST 2GiB;
      """
    And the active domain is "{{domain}}"
    Then within "30s" node "node-1" eventually reports scheduled "relay" "incoming" with "waiting_for=eu_only"
    Given client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      DROP PLACEMENT eu_only;
      DESCRIBE TRANSACTION;
      """
    Then the last command output contains
      """
      relay incoming: planned 2GiB, by MEMORY REQUEST 2GiB
      """
    When client "operator" executes these Plexus commands
      """
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the last command output contains
      """
          relay incoming: 2GiB, by its MEMORY REQUEST
      """
    When client "operator" executes these Plexus commands
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "relay" "incoming" is saved as placeholder "owner"
    And within "30s" node "node-1" eventually reports scheduled "relay" "incoming" owner equals placeholder "owner"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Each server has room for one of the relays. The first three each take a server of their own, and
  # the fourth fits nowhere.
  Scenario: The graph nodes of one change are planned beside each other
    Given every node starts with execution-data-memory-bytes = 1GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, id I64 );
      """
    And the active domain is "{{domain}}"
    And client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE RELAY first SCHEMA orders UNPARAMETRIZED MEMORY REQUEST 600MiB;
      CREATE RELAY second SCHEMA orders UNPARAMETRIZED MEMORY REQUEST 600MiB;
      CREATE RELAY third SCHEMA orders UNPARAMETRIZED MEMORY REQUEST 600MiB;
      DESCRIBE TRANSACTION;
      """
    Then the last command output does not contain
      """
      short by
      """
    When client "operator" executes these Plexus commands
      """
      CREATE RELAY fourth SCHEMA orders UNPARAMETRIZED MEMORY REQUEST 600MiB;
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the last command output contains
      """
      : planned 1200MiB, room 1GiB limited by data, short by 176MiB
      """

  # Writing a request down changes what is planned and nothing that runs: no pause, and the
  # deduplicator still knows what it has seen.
  Scenario Outline: ALTER writes, changes and drops a memory request while the graph runs on <cluster_size> nodes
    Given every node starts with execution-data-memory-bytes = 1GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 100 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY first_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge alter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress
        MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_tenant
            SET tenant = message.tenant
          FLUSH EACH 100ms MAX BATCH SIZE 1KiB;
      CREATE SCHEMA first_seen_key ( seq I64 );
      CREATE DEDUPLICATOR first_seen
        FROM notifications
        DEDUPLICATE ON SCHEMA first_seen_key INHERIT seq MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO first_notifications
          INHERIT ALL
          FLUSH EACH 100ms MAX BATCH SIZE 1KiB;
      CREATE SUBSCRIPTION observed TO first_notifications;
      START;
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "alter-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"seq":1,"tenant":"acme"}
      """
    Given client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      ALTER DEDUPLICATOR first_seen SET MEMORY REQUEST 20MiB;
      DESCRIBE TRANSACTION;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      pause: NO_PAUSE
      """
    And the last command output contains
      """
      deduplicator first_seen: planned 2000MiB, by MEMORY REQUEST 20MiB for each branch of by_tenant
          the most it can hold: at least 100KiB
      """
    When client "operator" executes these Plexus commands
      """
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the last command output contains
      """
      warning: the memory planned for this change does not fit
      """
    And the last command output contains
      """
          deduplicator first_seen: 2000MiB, by its MEMORY REQUEST
      """
    When client "operator" executes these Plexus commands
      """
      CREATE RELAY unrelated SCHEMA notification UNPARAMETRIZED;
      """
    Then the last command carries no memory warnings
    When client "operator" executes these Plexus commands
      """
      ALTER DEDUPLICATOR first_seen SET MEMORY REQUEST 1MiB;
      """
    Then the last command carries no memory warnings
    When client "operator" executes these Plexus commands
      """
      SHOW CREATE DEDUPLICATOR first_seen;
      """
    Then the last command output contains
      """
      MEMORY REQUEST 1MiB
      """
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
        deduplicator first_seen: planned 100MiB, by MEMORY REQUEST 1MiB for each branch of by_tenant
      """
    When client "operator" executes these Plexus commands
      """
      ALTER DEDUPLICATOR first_seen DROP MEMORY REQUEST;
      """
    Then the last command carries no memory warnings
    When client "operator" executes these Plexus commands
      """
      SHOW CREATE DEDUPLICATOR first_seen;
      """
    Then the last command output does not contain
      """
      MEMORY REQUEST
      """
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
        deduplicator first_seen: planned at least 100KiB, the most it can hold
      """
    When http payload is acknowledged within "60s" by node "node-1" with host "alter-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "alter-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"seq":2,"tenant":"acme"}
      """
    And the relay subscription does not receive a payload

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  # Until its broker reports the partitions of a topic, the cluster does not know how many units the
  # input has. All of them together are planned with 6,000 MiB either way, so that is known, and what
  # each of them needs is pending. The input reads no record until the partitions are known.
  Scenario Outline: A topic that reports its partitions late is planned as a whole first and by partition then on <cluster_size> nodes
    Given Kafka is running
    And every node starts with execution-data-memory-bytes = <data>
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "planned_{{test_id}}" exists with 3 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And the leader holds the partition topology it observes for domain "{{domain}}"
    And client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 3000 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      START;
      """
    And client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE KAFKA TOPIC INGESTOR orders_in
        FROM broker TOPIC 'planned_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        MEMORY REQUEST 2MiB
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      DESCRIBE TRANSACTION;
      """
    Then the last command output contains
      """
      ingestor orders_in: planned 6000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant
          the most it can hold: 3000MiB
          for each branch of by_tenant, output to orders: 1MiB
          its partitions are not known yet: 3000 branches of by_tenant in all, what each one is planned to hold is pending
      """
    And the last inspection plans memory where
      """
      /nodes/0/plan/node = {"kind": "Ingestor", "identifier": "orders_in"}
      /nodes/0/plan/planned = {"bytes": 6291456000, "at_least": false}
      /nodes/0/plan/units/AwaitingPartitions/branches = {"by_tenant": 3000}
      """
    When client "operator" executes these Plexus commands
      """
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the typed memory warnings are
      """
      pending: ingestor orders_in: 6291456000 by request
      pending: relay orders: 3145728000 by maximum
      """
    And the last command output contains
      """
      warning: an input has not reported its partitions yet, so what each partition is planned to hold is pending
        ingestor orders_in: 6000MiB in all, by its MEMORY REQUEST
      """
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
          its partitions are not known yet: 3000 branches of by_tenant in all, what each one is planned to hold is pending
      """
    And the leader holds the partition topology it observed for domain "{{domain}}"
    When the leader publishes the partition topology it observed for domain "{{domain}}"
    Then within "30s" the partitions the leader observed for ingestor "orders_in" are committed as epoch 0
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
      ingestor orders_in: planned 6000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant
          the most it can hold: 3000MiB
          for each branch of by_tenant, output to orders: 1MiB
          instances 0-2: 1000 branches of by_tenant each, planned 2000MiB each, on <servers>
      """
    And within "60s" every instance of ingestor "orders_in" reports running and ready on its scheduled owner

    Examples:
      | cluster_size | reader | data | servers                            |
      | 1            | node-1 | 8GiB | node-1 (3)                         |
      | 3            | node-3 | 3GiB | node-1 (1), node-2 (1), node-3 (1) |

  # The only server whose tag the rule admits is away when the topic reports its partitions. A running
  # domain has no unit without a server, so it does not take the partitions up yet. The total stays
  # planned, and DESCRIBE DOMAIN names the rule the input waits for. The partitions are placed once that
  # server is back, without another change.
  Scenario: An input that no server may take keeps its planned total and names the rule it waits for
    Given Kafka is running
    And every node starts with execution-data-memory-bytes = 8GiB
    And node-3 starts with node-tags = zone=eu
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And Kafka topic "waiting_{{test_id}}" exists with 3 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When leadership is transferred to node "node-1"
    Given the leader holds the partition topology it observes for domain "{{domain}}"
    And client "operator" is connected to node "node-1"
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 3000 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR orders_in
        FROM broker TOPIC 'waiting_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        MEMORY REQUEST 2MiB
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE PLACEMENT eu_only FOR orders_in, orders REQUIRE NODES WHERE tag('zone') = 'eu';
      COMMIT;
      """
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    Then the leader holds the partition topology it observed for domain "{{domain}}"
    And within "30s" DESCRIBE DOMAIN on node "node-1" contains
      """
      units waiting for node rules: none
      """
    When node "node-3" is stopped
    And the leader publishes the partition topology it observed for domain "{{domain}}"
    Then within "60s" the active session observes a server error containing
      """
      partition topology could not be published for domain '{{domain}}': no cluster node satisfies placement 'eu_only'
      """
    And within "30s" DESCRIBE DOMAIN on node "node-1" contains
      """
      units waiting for node rules: ingestor orders_in (eu_only), relay orders (eu_only)
      """
    And the last command output contains
      """
      ingestor orders_in: planned 6000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant
      """
    And the last command output contains
      """
      its partitions are not known yet: 3000 branches of by_tenant in all
      """
    When node "node-3" is started
    Then within "60s" DESCRIBE DOMAIN on node "node-1" contains
      """
          instances 0-2: 1000 branches of by_tenant each, planned 2000MiB each, on node-3 (3)
      """
    And the last command output contains
      """
      units waiting for node rules: none
      """

  # Every partition holds at least one branch, so more partitions than MAX BRANCHES can hold more
  # branches than it says.
  Scenario Outline: COMMIT warns about a topic with more partitions than MAX BRANCHES on <cluster_size> nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "crowded_{{test_id}}" exists with 5 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 8 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR orders_in
        FROM broker TOPIC 'crowded_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH EACH 100ms MAX BATCH SIZE 1KiB;
      START;
      """
    Then within "60s" every instance of ingestor "orders_in" reports running and ready on its scheduled owner
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
          instances 0-2: 2 branches of by_tenant each, planned 2KiB each, on node-
      """
    And the last command output contains
      """
          instances 3-4: 1 branch of by_tenant each, planned 1KiB each, on node-
      """
    Given client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 3;
      """
    Then the typed memory warnings are
      """
      crowded: by_tenant: partitions 5, max branches 3
      """
    And the last command output contains
      """
      warning: parametrizer by_tenant has 5 partitions but MAX BRANCHES 3; each partition holds at least one branch, so it can hold 5
      """
    When client "operator" executes these Plexus commands
      """
      CREATE RELAY unrelated SCHEMA event UNPARAMETRIZED;
      """
    Then the last command carries no memory warnings
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
        parametrizer by_tenant has 5 partitions but MAX BRANCHES 3; each partition holds at least one branch, so it can hold 5
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  # Each domain fits on its own. A restore creates them all in one go, so each of them finds the room
  # that the ones before it leave. The dry run and the restore say the same.
  Scenario Outline: A restore warns about the domains that together do not fit on <cluster_size> nodes
    Given every node starts with execution-data-memory-bytes = 1GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the server of node "restored-1" has 64GiB of RAM with 40GiB available
    And the server of node "restored-2" has 64GiB of RAM with 40GiB available
    And the server of node "restored-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is saved as placeholder "shop"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{shop}}_a;
      CREATE UNPACED DOMAIN {{shop}}_b;
      CREATE UNPACED DOMAIN {{shop}}_c;
      CREATE UNPACED DOMAIN {{shop}}_d;
      """
    Given the active domain is "{{shop}}_a"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA orders ( tenant STRING, id I64 );
      CREATE RELAY kept SCHEMA orders UNPARAMETRIZED MEMORY REQUEST 600MiB;
      """
    Given the active domain is "{{shop}}_b"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA orders ( tenant STRING, id I64 );
      CREATE RELAY kept SCHEMA orders UNPARAMETRIZED MEMORY REQUEST 600MiB;
      """
    Given the active domain is "{{shop}}_c"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA orders ( tenant STRING, id I64 );
      CREATE RELAY kept SCHEMA orders UNPARAMETRIZED MEMORY REQUEST 600MiB;
      """
    Given the active domain is "{{shop}}_d"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA orders ( tenant STRING, id I64 );
      CREATE RELAY kept SCHEMA orders UNPARAMETRIZED MEMORY REQUEST 600MiB;
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "cluster" from node "{{leader}}" into "planned.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{shop}}_d"
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    When the CLI restores "cluster --on-existing-user skip --dry-run" from "planned.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI dry run planned domain "{{shop}}_a" with 0 resource versions and 2 models
    And the CLI restore reports domain "{{shop}}_a" where
      """
      /memory_warnings = null
      """
    And the CLI restore reports domain "{{shop}}_d" where
      """
      /memory_warnings/shortfalls/0/room/bytes = <room_left>
      /memory_warnings/shortfalls/0/planned = {"bytes": 629145600, "at_least": false}
      /memory_warnings/shortfalls/0/short_by = {"bytes": <short_by>, "at_least": false}
      /memory_warnings/shortfalls/0/nodes/0/node = {"kind": "Relay", "identifier": "kept"}
      """
    And the CLI restore warns "domain '{{shop}}_d': the memory planned for this change does not fit"
    When the CLI restores "cluster --on-existing-user skip" from "planned.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore reports domain "{{shop}}_a" where
      """
      /memory_warnings = null
      """
    And the CLI restore reports domain "{{shop}}_d" where
      """
      /memory_warnings/shortfalls/0/room/bytes = <room_left>
      /memory_warnings/shortfalls/0/planned = {"bytes": 629145600, "at_least": false}
      /memory_warnings/shortfalls/0/short_by = {"bytes": <short_by>, "at_least": false}
      """
    And the CLI restore warns "domain '{{shop}}_d': the memory planned for this change does not fit"

    Examples:
      | cluster_size | room_left | short_by  |
      | 1            | 0         | 629145600 |
      | 3            | 444596224 | 184549376 |
