Feature: Narrow schedule activation on ownership change

  @planned-unaffected-continuity
  Scenario: Deduplicator state on an unaffected runtime node survives a drain
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        tenant STRING,
        transaction_id STRING,
        amount I64
      );

      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );

      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;

      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;

      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;

      CREATE RELAY spare_input SCHEMA transaction PARAMETRIZED BY by_tenant;

      CREATE RELAY spare_output SCHEMA transaction PARAMETRIZED BY by_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/narrow';

      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      CORDON NODE node-1;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION spare_route FROM spare_input
        PARAMETRIZED BY by_tenant
        TO spare_output
        INHERIT ALL
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_txns owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=spare_route owner=node-2
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION deduped_subscription TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/narrow"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/narrow"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/narrow"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/narrow"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/narrow"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      """
    And the relay subscription does not receive a payload within "2s"
    When these Plexus commands are executed through the client on node "node-1"
      """
      DRAIN NODE node-2;
      SHOW CLUSTER STATUS;
      """
    Then the last command output does not contain
      """
      - domain={{domain}} kind=junction name=spare_route owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_txns owner=node-1
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION deduped_after_drain TO deduped;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/narrow"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/narrow"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/narrow"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"}
      """

  Scenario: Live branch gauges stay continuous for an unaffected runtime node
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        tenant STRING,
        transaction_id STRING
      );

      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string
      );

      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;

      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_gauge_tenant SCHEMA tenant_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_gauge_tenant;

      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_gauge_tenant;

      CREATE RELAY spare_input SCHEMA transaction PARAMETRIZED BY by_gauge_tenant;

      CREATE RELAY spare_output SCHEMA transaction PARAMETRIZED BY by_gauge_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/gauge';

      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound
        INHERIT ALL
        PARAMETRIZED BY by_gauge_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_gauge_tenant
        TO deduped
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      CORDON NODE node-1;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION spare_route FROM spare_input
        PARAMETRIZED BY by_gauge_tenant
        TO spare_output
        INHERIT ALL
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION deduped_subscription TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/gauge"
      """
      {"tenant":"acme","transaction_id":"txn-warmup"}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/gauge"
      """
      {"tenant":"acme","transaction_id":"txn-1"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      "transaction_id":"txn-1"
      """
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_gauge_tenant"
      physical_node_id="node-1"
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DRAIN NODE node-2;
      SHOW CLUSTER STATUS;
      """
    Then the last command output does not contain
      """
      - domain={{domain}} kind=junction name=spare_route owner=node-2
      """
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_gauge_tenant"
      physical_node_id="node-1"
      """

  Scenario: REQUIRED WAIT retention on an unaffected reader survives another runtime node's move
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64,
        source STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer,
        source string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_wait_tenant SCHEMA tenant_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY tenant_state SCHEMA notification
        PARAMETRIZED BY by_wait_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_wait_tenant;

      CREATE RELAY enriched SCHEMA notification PARAMETRIZED BY by_wait_tenant;

      CREATE RELAY spare_input SCHEMA notification PARAMETRIZED BY by_wait_tenant;

      CREATE RELAY spare_output SCHEMA notification PARAMETRIZED BY by_wait_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT state_ingress
        ON edge
        PATH '/wait-state';

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/wait-ingest';

      CREATE HTTP ENDPOINT INGESTOR state_ingestor
        FROM state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO tenant_state
        INHERIT ALL
        PARAMETRIZED BY by_wait_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming
        INHERIT ALL
        PARAMETRIZED BY by_wait_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE JUNCTION enrich_events FROM incoming
        PARAMETRIZED BY by_wait_tenant
        USING MATERIALIZED STATE tenant_state REQUIRED WAIT
        TO enriched
        INHERIT ALL
        SET source = relay_state.tenant_state.source
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      CORDON NODE node-1;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION spare_route FROM spare_input
        PARAMETRIZED BY by_wait_tenant
        TO spare_output
        INHERIT ALL
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=enrich_events owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=spare_route owner=node-2
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION enriched_subscription TO enriched;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/wait-state"
      """
      {"tenant":"warmup","user_id":1,"source":"warmup-state"}
      """
    And node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/wait-ingest"
      """
      {"tenant":"warmup","user_id":2,"source":"input"}
      """
    And within "20s" the relay subscription receives a payload
      """
      {"source":"warmup-state","tenant":"warmup","user_id":2}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/wait-ingest"
      """
      {"tenant":"acme","user_id":10,"source":"input"}
      """
    Then the relay subscription does not receive a payload within "2s"
    When these Plexus commands are executed through the client on node "node-1"
      """
      DRAIN NODE node-2;
      SHOW CLUSTER STATUS;
      """
    Then the last command output does not contain
      """
      - domain={{domain}} kind=junction name=spare_route owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=enrich_events owner=node-1
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION enriched_after_drain TO enriched;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/wait-state"
      """
      {"tenant":"acme","user_id":1,"source":"acme-state"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/wait-state"
      """
      {"tenant":"acme","user_id":1,"source":"acme-state"}
      """
    Then within "15s" the relay subscription receives a payload
      """
      {"source":"acme-state","tenant":"acme","user_id":10}
      """

  Scenario: A partial window on an unaffected window processor survives a failover elsewhere
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );

      CREATE SCHEMA metric_summary (
        tenant STRING,
        sample_count I64,
        total_latency I64
      );

      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );

      CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;

      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_window_tenant SCHEMA tenant_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_window_tenant;

      CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_window_tenant;

      CREATE RELAY spare_input SCHEMA metric PARAMETRIZED BY by_window_tenant;

      CREATE RELAY spare_output SCHEMA metric PARAMETRIZED BY by_window_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/window';

      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_window_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE WINDOW PROCESSOR latency_window FROM metrics
        WIDTH 4 MESSAGES
        STEP 4 MESSAGES
        PARAMETRIZED BY by_window_tenant
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), total_latency = SUM(input.latency);
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-3;
      CORDON NODE node-1;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION spare_route FROM spare_input
        PARAMETRIZED BY by_window_tenant
        TO spare_output
        INHERIT ALL
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      UNCORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=window_processor name=latency_window owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=spare_route owner=node-3
      """
    And the last cluster status owner for scheduled "junction" "spare_route" is saved as placeholder "stopped_spare_owner"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION metric_summaries_subscription TO metric_summaries;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/window"
      """
      {"tenant":"acme","latency":10}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/window"
      """
      {"tenant":"acme","latency":20}
      """
    Then the relay subscription does not receive a payload within "2s"
    When node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "30s" node "node-1" eventually reports scheduled "junction" "spare_route" owner different from placeholder "stopped_spare_owner"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/window"
      """
      {"tenant":"acme","latency":30}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/window"
      """
      {"tenant":"acme","latency":40}
      """
    Then within "20s" the relay subscription receives a payload
      """
      {"sample_count":4,"tenant":"acme","total_latency":100}
      """

  @planned-group-handoff
  Scenario: Moving a REQUIRE COLOCATION group restarts only its members
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        tenant STRING,
        transaction_id STRING
      );

      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string
      );

      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;

      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_group_tenant SCHEMA tenant_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_group_tenant;

      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_group_tenant;

      CREATE RELAY corridor_input SCHEMA transaction PARAMETRIZED BY by_group_tenant;

      CREATE RELAY corridor_stage SCHEMA transaction PARAMETRIZED BY by_group_tenant;

      CREATE RELAY corridor_output SCHEMA transaction PARAMETRIZED BY by_group_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/group';

      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound
        INHERIT ALL
        PARAMETRIZED BY by_group_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_group_tenant
        TO deduped
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      CORDON NODE node-1;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION corridor_source FROM corridor_input
        PARAMETRIZED BY by_group_tenant
        TO corridor_stage
        INHERIT ALL
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-3;
      CORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION corridor_emitter FROM corridor_stage
        PARAMETRIZED BY by_group_tenant
        TO corridor_output
        INHERIT ALL
        FLUSH IMMEDIATE;

      CREATE PLACEMENT keep_corridor_local
        FROM corridor_source TO corridor_emitter PREFER COLOCATION RANK 1;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      UNCORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_txns owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=corridor_source owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=corridor_emitter owner=node-3
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION deduped_subscription TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/group"
      """
      {"tenant":"acme","transaction_id":"txn-warmup"}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/group"
      """
      {"tenant":"acme","transaction_id":"txn-1"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      "transaction_id":"txn-1"
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PLACEMENT keep_corridor_local SET POLICY REQUIRE COLOCATION;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    And the last command output contains
      """
      planned relocations: 2
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "consolidated_owner"
    And within "10s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner equals placeholder "consolidated_owner"
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_txns owner=node-1
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION deduped_after_group_move TO deduped;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/group"
      """
      {"tenant":"acme","transaction_id":"txn-1"}
      """
    Then the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/group"
      """
      {"tenant":"acme","transaction_id":"txn-2"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      "transaction_id":"txn-2"
      """

  Scenario: A reader keeps running when its materialized relay moves
    Given runtime replication is configured with replica count 1 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-1;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64,
        source STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer,
        source string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_move_tenant SCHEMA tenant_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY tenant_state SCHEMA notification
        PARAMETRIZED BY by_move_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_move_tenant;

      CREATE RELAY enriched SCHEMA notification PARAMETRIZED BY by_move_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT state_ingress
        ON edge
        PATH '/move-state';

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/move-ingest';

      CREATE HTTP ENDPOINT INGESTOR state_ingestor
        FROM state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO tenant_state
        INHERIT ALL
        PARAMETRIZED BY by_move_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming
        INHERIT ALL
        PARAMETRIZED BY by_move_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION enrich_events FROM incoming
        PARAMETRIZED BY by_move_tenant
        USING MATERIALIZED STATE tenant_state REQUIRED WAIT
        TO enriched
        INHERIT ALL
        SET source = relay_state.tenant_state.source
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=enrich_events owner=node-1
      """
    And the last cluster status owner for scheduled "relay" "tenant_state" is saved as placeholder "relay_owner"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION enriched_subscription TO enriched;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/move-state"
      """
      {"tenant":"warmup","user_id":1,"source":"warmup-state"}
      """
    And node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/move-ingest"
      """
      {"tenant":"warmup","user_id":2,"source":"input"}
      """
    And within "20s" the relay subscription receives a payload
      """
      {"source":"warmup-state","tenant":"warmup","user_id":2}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/move-ingest"
      """
      {"tenant":"acme","user_id":10,"source":"input"}
      """
    Then the relay subscription does not receive a payload within "2s"
    When these Plexus commands are executed through the client on node "node-1"
      """
      DRAIN NODE {{relay_owner}};
      """
    Then within "15s" node "node-1" eventually reports scheduled "relay" "tenant_state" owner different from placeholder "relay_owner"
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=enrich_events owner=node-1
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION enriched_after_move TO enriched;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/move-state"
      """
      {"tenant":"acme","user_id":1,"source":"acme-state"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/move-state"
      """
      {"tenant":"acme","user_id":1,"source":"acme-state"}
      """
    Then within "15s" the relay subscription receives a payload
      """
      {"source":"acme-state","tenant":"acme","user_id":10}
      """

  @kept_ingestor_offsets @deloxide_stress
  Scenario: A Kafka ingestor keeps committing its domain offsets after their replica is lost
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "offset_replica_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'offset_replica_{{test_id}}'
          OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "metric_ingestor" is saved as placeholder "offset_owner"
    And the first replica for scheduled "ingestor" "metric_ingestor" in the last cluster status is saved as placeholder "offset_replica"
    When these Plexus commands are executed on node "{{offset_owner}}"
      """
      CREATE SUBSCRIPTION raw_metrics_subscription TO raw_metrics;
      """
    And Kafka message is published to topic "offset_replica_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "value":1
      """
    When node "{{offset_replica}}" is stopped
    Then node "{{offset_owner}}" eventually observes a stable leader
    And within "30s" node "{{offset_owner}}" eventually reports scheduled "ingestor" "metric_ingestor" replicas without placeholder "offset_replica"
    And within "5s" node "{{offset_owner}}" eventually reports scheduled "ingestor" "metric_ingestor" owner equals placeholder "offset_owner"
    When Kafka message is published to topic "offset_replica_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    And Kafka message is published to topic "offset_replica_{{test_id}}"
      """
      {"value":3,"tenant":"alpha"}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "value":2
      "value":3
      """
    When the CLI backs up "domain {{domain}} --timeout 30s" from node "{{offset_owner}}" into "offsets.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "offsets.nvxb" as json through node "{{offset_owner}}"
    Then the described backup records Kafka domain offset 3 for ingestor "metric_ingestor"

  @kept_ingestor_offsets @deloxide_stress
  Scenario: A Kafka ingestor commits each record once while the replica of its domain offsets is replaced
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "offset_rebind_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'offset_rebind_{{test_id}}'
          OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "metric_ingestor" is saved as placeholder "offset_owner"
    And the first replica for scheduled "ingestor" "metric_ingestor" in the last cluster status is saved as placeholder "offset_replica"
    When these Plexus commands are executed on node "{{offset_owner}}"
      """
      CREATE SUBSCRIPTION raw_metrics_subscription TO raw_metrics;
      """
    And Kafka message is published to topic "offset_rebind_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "value":1
      """
    # The owner binds the offsets to their new replica, and stays there while the ingestor goes on
    # reading and committing.
    Given the rebind of ingestor "metric_ingestor" in domain "{{domain}}" on node "{{offset_owner}}" pauses once its placement is bound
    When node "{{offset_replica}}" is stopped
    Then the rebind in domain "{{domain}}" on node "{{offset_owner}}" reaches its pause
    When Kafka message is published to topic "offset_rebind_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "value":2
      """
    And node "{{offset_owner}}" observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually equals 2
      """
      domain="{{domain}}"
      ingestor="metric_ingestor"
      operation="acknowledge"
      outcome="succeeded"
      """
    When the paused rebind in domain "{{domain}}" on node "{{offset_owner}}" is released
    Then node "{{offset_owner}}" eventually observes a stable leader
    And within "30s" node "{{offset_owner}}" eventually reports scheduled "ingestor" "metric_ingestor" replicas without placeholder "offset_replica"
    When Kafka message is published to topic "offset_rebind_{{test_id}}"
      """
      {"value":3,"tenant":"alpha"}
      """
    # A record delivered a second time would arrive before the one published after it.
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "value":3
      """
    And node "{{offset_owner}}" observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      ingestor="metric_ingestor"
      operation="acknowledge"
      outcome="succeeded"
      """
    And node "{{offset_owner}}" observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="metric_ingestor"
      operation="acknowledge"
      outcome="failed"
      """
    When the CLI backs up "domain {{domain}} --timeout 30s" from node "{{offset_owner}}" into "offsets.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "offsets.nvxb" as json through node "{{offset_owner}}"
    Then the described backup records Kafka domain offset 3 for ingestor "metric_ingestor"
