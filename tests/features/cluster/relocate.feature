Feature: Relocating runtime nodes onto a named cluster node

  @ownership-state-handoff
  Scenario: Immediate materialized relay relocation transfers the final owner state
    Given runtime replication is configured with replica count 1 and snapshot interval "1h"
    And runtime state replicas skip their first synchronization
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA state_event ( tenant STRING, id I64 );
      CREATE WIRE JSON SCHEMA state_event_wire MODE STRICT (
        tenant string,
        id integer
      );
      CREATE WIRE JSON CODEC state_event_codec
        FROM WIRE SCHEMA state_event_wire
        TO SCHEMA state_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY moving_state SCHEMA state_event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT INGESTOR state_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING state_event_codec
        TO moving_state INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      DESCRIBE RELAY moving_state;
      """
    Then the last command output owner is saved as placeholder "state_owner"
    And the first replica in the last command output is saved as placeholder "state_destination"
    When http payload is posted to node "node-1" with host "state-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","id":1}
      """
    Then within "10s" node "{{state_owner}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":1,"tenant":"acme"}}
      """
    And node "{{state_owner}}" observability metric "nervix_graph_node_shared_state_input_bytes" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      kind="relay"
      node="moving_state"
      """
    When these Plexus commands are executed on the active session
      """
      RELOCATE RELAY moving_state ONTO NODE {{state_destination}} IGNORE PREFERENCES;
      """
    Then within "10s" node "{{state_destination}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":1,"tenant":"acme"}}
      """

    And node "{{state_destination}}" observability metric "nervix_graph_node_shared_state_input_bytes" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      kind="relay"
      node="moving_state"
      """

  @ownership-state-handoff
  Scenario: A relocated relay releases its Transfer Extra before waiting to open stored state
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA state_event ( tenant STRING, id I64 );
      CREATE WIRE JSON SCHEMA state_event_wire MODE STRICT (
        tenant string,
        id integer
      );
      CREATE WIRE JSON CODEC state_event_codec
        FROM WIRE SCHEMA state_event_wire
        TO SCHEMA state_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY moving_state SCHEMA state_event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge install-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT INGESTOR state_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING state_event_codec
        TO moving_state INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And http payload is posted to node "node-1" with host "install-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","id":1}
      """
    And http payload is posted to node "node-1" with host "install-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"beta","id":2}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":1,"tenant":"acme"}}
      {"branch":{"tenant":"beta"},"fields":{"id":2,"tenant":"beta"}}
      """
    # With Data full, the relocation uses the Transfer Extra for its receive. The received
    # checkpoint goes to disk before the destination waits for state-read room to open it.
    When data memory on node "node-2" keeps only "0" bytes free
    And state-read memory on node "node-2" keeps only "1" bytes free
    And these Plexus commands begin executing in the background
      """
      RELOCATE RELAY moving_state ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "60s" a charge waits for state-read memory on node "node-2"
    And within "30s" node "node-2" observability metric "nervix_data_extra_used_bytes" with labels eventually equals 0
      """
      extra="transfer"
      """
    When data memory on node "node-2" is released
    And state-read memory on node "node-2" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And within "30s" node "node-2" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":1,"tenant":"acme"}}
      {"branch":{"tenant":"beta"},"fields":{"id":2,"tenant":"beta"}}
      """

  @ownership-state-handoff
  Scenario: A persisted owner checkpoint promptly wakes its replica
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And runtime state replicas skip their first synchronization
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA state_event ( tenant STRING, id I64 );
      CREATE WIRE JSON SCHEMA state_event_wire MODE STRICT (
        tenant string,
        id integer
      );
      CREATE WIRE JSON CODEC state_event_codec
        FROM WIRE SCHEMA state_event_wire
        TO SCHEMA state_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY moving_state SCHEMA state_event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT INGESTOR state_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING state_event_codec
        TO moving_state INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      DESCRIBE RELAY moving_state;
      """
    Then the last command output owner is saved as placeholder "state_owner"
    And the first replica in the last command output is saved as placeholder "state_replica"
    When http payload is posted to node "node-1" with host "state-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","id":1}
      """
    Then within "10s" node "{{state_owner}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":1,"tenant":"acme"}}
      """
    And within "10s" node "{{state_replica}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":1,"tenant":"acme"}}
      """

  @ownership-state-handoff
  Scenario: Relocating a stopped domain preserves branch-local deduplication state
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge stopped-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/stopped';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    When http payload is posted to node "node-1" with host "stopped-{{test_id}}.example.com" path "/stopped"
      """
      {"tenant":"acme","transaction_id":"txn-1"}
      """
    And http payload is posted to node "node-1" with host "stopped-{{test_id}}.example.com" path "/stopped"
      """
      {"tenant":"beta","transaction_id":"txn-1"}
      """
    Then within "10s" the relay subscription receives payloads
      """
      {"tenant":"acme","transaction_id":"txn-1"}
      {"tenant":"beta","transaction_id":"txn-1"}
      """
    When these Plexus commands are executed on the active session
      """
      STOP;
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      START;
      """
    Then the last command output contains
      """
      starting domain '{{domain}}'
      """
    When http payload is posted to node "node-1" with host "stopped-{{test_id}}.example.com" path "/stopped"
      """
      {"tenant":"acme","transaction_id":"txn-1"}
      """
    And http payload is posted to node "node-1" with host "stopped-{{test_id}}.example.com" path "/stopped"
      """
      {"tenant":"beta","transaction_id":"txn-1"}
      """
    Then the relay subscription does not receive a payload within "5s"

  @ownership-state-handoff
  Scenario: Relocating an empty stopped processor prepares an explicit empty checkpoint
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge empty-stopped-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/empty-stopped';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      START;
      """
    Then the last command output contains
      """
      starting domain '{{domain}}'
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    When http payload is posted to node "node-1" with host "empty-stopped-{{test_id}}.example.com" path "/empty-stopped"
      """
      {"tenant":"acme","transaction_id":"txn-1"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"tenant":"acme","transaction_id":"txn-1"}
      """

  @ownership-state-handoff
  Scenario: A destination guest that rejects transferred WASM state aborts relocation
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-rejecting WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE rejecting_guest;
      UPLOAD RESOURCE rejecting_guest VERSION '{{wasm_processor}}';
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( value I32 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY raw_events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY restored_events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge rejecting-wasm-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/rejecting-wasm';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO raw_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR stateful_guest FROM raw_events
        USING RESOURCE rejecting_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO restored_events SET value = value;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_seen TO restored_events;
      """
    When http payload is posted to node "node-1" with host "rejecting-wasm-{{test_id}}.example.com" path "/rejecting-wasm"
      """
      {"value":1}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"value":1}
      """
    When these Plexus commands fail with "wasm processor 'stateful_guest' application state restoration failed (unparametrized, resource 'rejecting_guest' version 1 file 'processors/filter_even.wasm', export 'nervix_load_state', saved state revision"
      """
      RELOCATE WASM PROCESSOR stateful_guest ONTO NODE node-2 IGNORE PREFERENCES;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=wasm_processor name=stateful_guest owner=node-1
      """

  @ownership-state-handoff @shutdown_qualification
  Scenario: A destination restart after preparation aborts the ownership handoff
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA event ( id I64 );
      CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outbound SCHEMA event UNPARAMETRIZED;
      CREATE JUNCTION moving_route FROM inbound UNPARAMETRIZED
        TO outbound INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    # Only the move this handoff prepared may still reach node-2. A leader that cannot record the
    # first run's outcome, because leadership moved or its lease went unconfirmed, runs the command
    # again under its reference, and that later run plans a new move, which the cordon refuses.
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      """
    And node "node-2" is stopped
    And node "node-2" is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports interconnect to "node-1" as "connected"
    # Every node now plans against node-2's new run: the coordinator finds its incarnation changed,
    # and a later run finds node-2 cordoned rather than terminating.
    And every other node's gossip eventually lists a run of node "node-2" that is not terminating
    When the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution fails because either "destination node 'node-2' changed process incarnation during ownership handoff" or "node 'node-2' is cordoned"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=moving_route owner=node-1
      """
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE node-2;
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=moving_route owner=node-2
      """

  # The leader that ran the aborted handoff loses leadership before it records the outcome, so the
  # next leader runs the relocation again. That run plans a new move onto node-2's new run, which
  # would succeed without the cordon.
  @ownership-state-handoff @shutdown_qualification
  Scenario: A destination restart after preparation aborts the ownership handoff when leadership moves before its outcome is recorded
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA event ( id I64 );
      CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outbound SCHEMA event UNPARAMETRIZED;
      CREATE JUNCTION moving_route FROM inbound UNPARAMETRIZED
        TO outbound INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      """
    And node "node-2" is stopped
    And node "node-2" is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports interconnect to "node-1" as "connected"
    And every other node's gossip eventually lists a run of node "node-2" that is not terminating
    Given leadership moves from node "node-1" to node "node-3" before its next command outcome is recorded
    When the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the leadership move before the command outcome record completed
    And the background Plexus execution fails with "node 'node-2' is cordoned"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=moving_route owner=node-1
      """
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE node-2;
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=moving_route owner=node-2
      """

  @ownership-state-handoff
  Scenario: A deduplicator whose destination restarts before activation resumes there with its state while the domain's other route keeps every record
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA audit_entry ( tenant STRING, audited_id STRING );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY audited SCHEMA audit_entry PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/restarted-destination';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION audit_route FROM inbound PARAMETRIZED BY by_tenant
        TO audited SET tenant = input.tenant, audited_id = input.transaction_id
        FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      CREATE SUBSCRIPTION audited_seen TO audited;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/restarted-destination"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives exactly one payload for each fragment set
      """
      {"amount":1,"tenant":"acme","transaction_id":"txn-warmup"} | key={"tenant":"acme"}
      {"audited_id":"txn-warmup","tenant":"acme"} | key={"tenant":"acme"}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/restarted-destination"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/restarted-destination"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      {"audited_id":"txn-1","tenant":"acme"} | key={"tenant":"acme"}
      {"audited_id":"txn-1","tenant":"beta"} | key={"tenant":"beta"}
      """
    # The move switches with node-2 as the deduplicator's owner, and node-2 restarts before the
    # move's executor asks it to activate the move. The restarted node-2 kept the copy the move
    # prepared while the move is recorded, runs the moved deduplicator from it, and answers the
    # activation, so the move ends and its command answers once with the move it made.
    Given ownership handoff for domain "{{domain}}" pauses before activation
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff activation pause for domain "{{domain}}" is reached
    When node "node-2" is stopped
    And node "node-2" is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports interconnect to "node-1" as "connected"
    And every other node's gossip eventually lists a run of node "node-2" that is not terminating
    And within "60s" node "node-1" eventually describes the current run of node "node-2" as recorded
    When the ownership handoff activation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """
    # Read the status apart from the session that holds both subscriptions, which stays open
    # wherever leadership has gone.
    When this Plexus command request is executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_txns owner=node-2
      """
    # The deduplicator keeps the keys it saw before the move, so acme's repeated transaction is
    # dropped. The audit route never moved and passes every record of both tenants once.
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/restarted-destination"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/restarted-destination"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/restarted-destination"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      {"audited_id":"txn-1","tenant":"acme"} | key={"tenant":"acme"}
      {"audited_id":"txn-2","tenant":"beta"} | key={"tenant":"beta"}
      {"audited_id":"txn-2","tenant":"acme"} | key={"tenant":"acme"}
      {"amount":21,"tenant":"beta","transaction_id":"txn-2"} | key={"tenant":"beta"}
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"} | key={"tenant":"acme"}
      """
    And the relay subscription does not receive a payload within "5s"

  # The destination restarts after it confirmed its copy of the deduplicator's state and before
  # the move switches. Its new run's record is not committed yet, so the move's switch can still
  # pass, as when a restarted node's announcement is slow to commit. The restarted destination keeps
  # the copy it reloaded while the move is recorded. Once its new run is recorded, it applies the
  # switch and runs the moved deduplicator from that copy.
  @ownership-state-handoff @shutdown_qualification
  Scenario: A destination that restarts between confirming a move and its commit starts the moved deduplicator with its state
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/relocate';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      """
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When node "node-2" is stopped
    And node "node-2" holds back the announcement of its node record
    And the recorded moves node "node-2" applies are observed
    And node "node-2" is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports interconnect to "node-1" as "connected"
    Given command finalization on node "node-1" pauses before its outcome is recorded
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then within "30s" node "node-1" eventually reports status containing "- domain={{domain}} kind=deduplicator name=dedup_txns owner=node-2"
    When node "node-2" announces its node record again
    # A node applies the committed state only once its own run is recorded.
    Then node "node-2" eventually applies the recorded moves
    # A leader that cannot record the coordinator's outcome runs the relocation again. The outcome
    # waits until node-2's new run is recorded, so a later run finds the deduplicator on node-2
    # rather than node-2 without a committed record.
    Then the command finalization pause on node "node-1" is reached
    And within "60s" node "node-1" eventually describes the current run of node "node-2" as recorded
    When the command finalization pause on node "node-1" is released
    # The move switched and its executor activated it on node-2's new run, which kept the copy, so
    # the relocation answers once with the move it made, whichever run of the command answers.
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """
    And node "node-2" observability metric "nervix_graph_node_private_state_bytes" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      kind="deduplicator"
      node="dedup_txns"
      """
    And node "node-1" observability metric "nervix_graph_node_private_state_bytes" with labels is eventually absent
      """
      domain="{{domain}}"
      kind="deduplicator"
      node="dedup_txns"
      """
    # The move's end releases its hold once each node runs the move, so fresh transactions show
    # when records reach the moved deduplicator again before repeats are checked.
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-probe","amount":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-probe","amount":4}
      """
    Then within "120s" the relay subscription receives payloads
      """
      {"amount":3,"tenant":"acme","transaction_id":"txn-probe"}
      {"amount":4,"tenant":"beta","transaction_id":"txn-probe"}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    Then within "15s" the relay subscription receives payloads
      """
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"}
      {"amount":21,"tenant":"beta","transaction_id":"txn-2"}
      """

  # The other ordering: the restarted destination's new run is recorded before the held commit, so
  # the move was planned against a record the cluster no longer holds and its commit is refused.
  # The deduplicator stays on its owner with every key it has seen.
  @ownership-state-handoff @shutdown_qualification
  Scenario: A destination that restarts between confirming a move and its commit and is recorded again first leaves the deduplicator on its owner with its state
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/relocate';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      """
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When node "node-2" is stopped
    And node "node-2" is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports interconnect to "node-1" as "connected"
    And within "30s" node "node-1" eventually describes the current run of node "node-2" as recorded
    Given command finalization on node "node-1" pauses before its outcome is recorded
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then the command finalization pause on node "node-1" is reached
    # The commit has been refused for node-2's new record. A leader that cannot record that outcome
    # runs the relocation again and plans a new move onto node-2's recorded run, which the cordon
    # refuses; applied only now, the cordon leaves the refusal to the new record alone. Both
    # commands go apart from the session that holds the subscription, which stays open wherever
    # leadership has gone.
    When this Plexus command request is executed on the leader node
      """
      CORDON NODE node-2;
      """
    Then the last command request succeeded
    When the command finalization pause on node "node-1" is released
    Then the background Plexus execution fails because either "node eligibility changed" or "node 'node-2' is cordoned"
    When this Plexus command request is executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_txns owner=node-1
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-probe","amount":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-probe","amount":4}
      """
    Then within "120s" the relay subscription receives payloads
      """
      {"amount":3,"tenant":"acme","transaction_id":"txn-probe"}
      {"amount":4,"tenant":"beta","transaction_id":"txn-probe"}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    Then within "15s" the relay subscription receives payloads
      """
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"}
      {"amount":21,"tenant":"beta","transaction_id":"txn-2"}
      """

  # The coordinator stalls after the destination confirmed its copy of the deduplicator's state and
  # before it commits the move, for longer than twice the entity gate deadline. No deadline ends the
  # move's hold while the coordinator still leads: the records that arrive meanwhile wait at it, so
  # the deduplicator on its owner never moves past the copy the move installs. Once the move is
  # committed they reach the deduplicator on its new owner, which knows every key the old one saw.
  @ownership-state-handoff @shutdown_qualification
  Scenario: A relocation that commits long after the entity gate deadline keeps its hold and every key the deduplicator saw
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And entity gate deadline is configured as "5s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/late-commit';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      """
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    # The ingestor handed relay inbound its fourth row by now, and that row waits at the relay's hold:
    # the relay counts a row once it takes it, and its count stays at the three rows sent before the
    # move. While the fourth row waits, the ingestor takes nothing further, so the fifth waits behind it.
    Then node "node-1" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      domain="{{domain}}"
      target_kind="INGESTOR"
      target="ingestor_txns"
      direction="sent"
      relay="inbound"
      """
    And the ownership handoff commit pause for domain "{{domain}}" is still held after 3 entity gate deadlines
    And node "node-1" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      domain="{{domain}}"
      target_kind="INGESTOR"
      target="ingestor_txns"
      direction="sent"
      relay="inbound"
      """
    And node "node-1" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="RELAY"
      target="inbound"
      direction="received"
      """
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """
    And within "30s" node "node-1" eventually reports status containing "- domain={{domain}} kind=deduplicator name=dedup_txns owner=node-2"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      {"amount":21,"tenant":"beta","transaction_id":"txn-2"} | key={"tenant":"beta"}
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"} | key={"tenant":"acme"}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    Then the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"acme","transaction_id":"txn-3","amount":12}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/late-commit"
      """
      {"tenant":"beta","transaction_id":"txn-3","amount":22}
      """
    # A branch keeps its rows in order, so a repeated row that passed late arrives before its txn-3.
    Then within "15s" the relay subscription receives exactly one payload for each fragment set
      """
      {"amount":12,"tenant":"acme","transaction_id":"txn-3"} | key={"tenant":"acme"}
      {"amount":22,"tenant":"beta","transaction_id":"txn-3"} | key={"tenant":"beta"}
      """

  # Leadership moves after the destination confirmed its copy of the deduplicator's state and before
  # the coordinator commits the move. The new leader ends the hold that the former leader's move
  # left, and runs the relocation again itself. The former leader's commit, released only afterwards,
  # must not install its copy: the deduplicator keeps every key it saw, wherever it ran.
  #
  # The new leader asks the other nodes to hold the deduplicator as soon as it leads. Node-2 has not
  # learned of the election when that request reaches it, and it still keeps the former leader's hold
  # until it catches up. It waits until it sees the new leader, and then, as the move's destination,
  # until the new leader's reconciliation has ended the former hold, instead of refusing either. The
  # gate deadline leaves room for those waits, so the operator's relocation still completes.
  @ownership-state-handoff @shutdown_qualification @slots_4
  Scenario: A relocation whose leader loses its leadership before the commit loses no key the deduplicator saw
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And entity gate deadline is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moved-leadership';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      """
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Given a planned move's request for its hold in domain "{{domain}}" pauses when it reaches node "node-2"
    When consensus connectivity for node "node-2" is blocked
    And leadership is transferred from node "node-1" to node "node-3"
    Then the planned move's request for its hold in domain "{{domain}}" is paused on node "node-2"
    When the planned move's paused request for its hold in domain "{{domain}}" goes on at node "node-2"
    And consensus connectivity for node "node-2" is restored
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      {"amount":21,"tenant":"beta","transaction_id":"txn-2"} | key={"tenant":"beta"}
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"} | key={"tenant":"acme"}
      """
    And within "60s" node "node-1" eventually reports status containing "- domain={{domain}} kind=deduplicator name=dedup_txns owner=node-2"
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then within "60s" the background Plexus execution reaches a terminal outcome
    And within "30s" node "node-1" eventually reports status containing "- domain={{domain}} kind=deduplicator name=dedup_txns owner=node-2"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    Then the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"acme","transaction_id":"txn-3","amount":12}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/moved-leadership"
      """
      {"tenant":"beta","transaction_id":"txn-3","amount":22}
      """
    Then within "15s" the relay subscription receives payloads
      """
      {"amount":12,"tenant":"acme","transaction_id":"txn-3"}
      {"amount":22,"tenant":"beta","transaction_id":"txn-3"}
      """

  @ownership-state-handoff @shutdown_qualification @slots_2
  Scenario: A lost prepare response ends its move before a later relocation
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And entity gate deadline is configured as "1s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id I64 );
      CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outbound SCHEMA event UNPARAMETRIZED;
      CREATE JUNCTION moving_route FROM inbound UNPARAMETRIZED
        TO outbound INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Given ownership handoff for domain "{{domain}}" pauses before its prepare response
    When these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff prepare response pause for domain "{{domain}}" is reached
    And the background Plexus execution fails with "timed out preparing"
    When the ownership handoff prepare response pause for domain "{{domain}}" is released
    And physical time passes for "500ms"
    And these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=moving_route owner=node-2
      """

  @ownership-state-handoff @shutdown_qualification
  Scenario: Canceling the coordinator after preparation does not strand the destination
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id I64 );
      CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outbound SCHEMA event UNPARAMETRIZED;
      CREATE JUNCTION moving_route FROM inbound UNPARAMETRIZED
        TO outbound INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When the background Plexus execution is canceled
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    And physical time passes for "1s"
    And these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=moving_route owner=node-2
      """

  @ownership-state-handoff @shutdown_qualification @slots_12
  Scenario: A new leader ends a move left before its switch, and a later relocation moves the unit
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And entity gate deadline is configured as "1s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id I64 );
      CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outbound SCHEMA event UNPARAMETRIZED;
      CREATE JUNCTION moving_route FROM inbound UNPARAMETRIZED
        TO outbound INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And leadership is transferred to node "node-3"
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When leadership is transferred to node "node-1"
    Then node "node-1" eventually reports leader "node-1"
    When physical time passes for "3s"
    And the background Plexus execution is canceled
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    And node "node-3" is stopped
    And physical time passes for "12s"
    And these Plexus commands are executed through the client on node "node-1"
      """
      RELOCATE JUNCTION moving_route ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=moving_route owner=node-2
      """

  @ownership-state-handoff
  Scenario: Owner loss promotes a replica with visible unverified state
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And runtime state replicas skip their first synchronization
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA state_event ( tenant STRING, id I64 );
      CREATE WIRE JSON SCHEMA state_event_wire MODE STRICT (
        tenant string,
        id integer
      );
      CREATE WIRE JSON CODEC state_event_codec
        FROM WIRE SCHEMA state_event_wire
        TO SCHEMA state_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY moving_state SCHEMA state_event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge forced-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/forced-state';
      CREATE HTTP ENDPOINT INGESTOR state_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING state_event_codec
        TO moving_state INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      DESCRIBE RELAY moving_state;
      """
    Then the last command output owner is saved as placeholder "failed_state_owner"
    And the first replica in the last command output is saved as placeholder "promoted_state_replica"
    When http payload is posted to node "node-1" with host "forced-state-{{test_id}}.example.com" path "/forced-state"
      """
      {"tenant":"acme","id":7}
      """
    Then within "10s" node "{{promoted_state_replica}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":7,"tenant":"acme"}}
      """
    # Forced recovery reads the stored copy of the relay from the replica.
    When these Plexus commands are executed on the leader node
      """
      SYNC DURABLE TO 1 REPLICAS CANCEL AFTER 60s;
      """
    When node "{{failed_state_owner}}" is stopped
    Then node "{{promoted_state_replica}}" eventually observes a stable leader
    And within "20s" node "{{promoted_state_replica}}" eventually reports scheduled "relay" "moving_state" owner equals placeholder "promoted_state_replica"
    And within "10s" node "{{promoted_state_replica}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":7,"tenant":"acme"}}
      """
    When these Plexus commands are executed through the client on node "{{promoted_state_replica}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      transition_from={{failed_state_owner}} state_recovery=unverified
      """

  @ownership-state-handoff
  Scenario: Owner loss without a replica publishes an explicit state reset
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA state_event ( tenant STRING, id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY moving_state SCHEMA state_event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      START;
      DESCRIBE RELAY moving_state;
      """
    Then the last command output owner is saved as placeholder "failed_state_owner"
    And a node other than placeholder "failed_state_owner" is saved as placeholder "surviving_node"
    When node "{{failed_state_owner}}" is stopped
    Then node "{{surviving_node}}" eventually observes a stable leader
    And within "20s" node "{{surviving_node}}" eventually reports scheduled "relay" "moving_state" owner different from placeholder "failed_state_owner"
    When these Plexus commands are executed through the client on node "{{surviving_node}}"
      """
      SHOW RELAY moving_state MATERIALIZED STATE record;
      """
    Then the last command output contains
      """
      rows: 0
      """
    When these Plexus commands are executed through the client on node "{{surviving_node}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      transition_from={{failed_state_owner}} state_recovery=reset resets=materialized_relay:missing_checkpoint
      """

  Scenario: Relocating a deduplicator moves it and resumes deduplication on the destination
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/relocate';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      """
    When within "20s" every node applies the same schedule records of the active domain, which are captured
    And these Plexus commands are executed on the active session
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      relocation onto node 'node-2'
      quiesce level: ENTITY_PAUSE
      """
    And the last command output contains
      """
      - kind=deduplicator name=dedup_txns group=1 strategy=follow reason=selected owner=node-1 moves=yes replicas=- promoted_replica=no
      """
    And the last command output contains
      """
      unsatisfied preferences: 0
      """
    And the last command output contains
      """
      hold duration:
      """
    And within "20s" every node applies a later record of "deduplicator" "dedup_txns" and no other change of the active domain's schedule records
    When these Plexus commands are executed on the active session
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_txns owner=node-2
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    Then the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    Then within "15s" the relay subscription receives payloads
      """
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"}
      {"amount":21,"tenant":"beta","transaction_id":"txn-2"}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relocate"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then the relay subscription does not receive a payload within "5s"

  # A junction that stays sits between the units a relocation moves: it reads the relay the moved
  # ingestor writes and writes the relay a moved junction reads. The relocation holds that relay
  # only once the moved units upstream of it drained, so a record still on its way through the
  # junction that stays reaches the moved junction, the ingestor commits its offset, and the
  # relocation completes rather than waiting for a record its own hold stops.
  @ownership-state-handoff
  Scenario: A relocation holds a relay a staying unit writes only once the moved units upstream of it drained
    Given Kafka is running
    And the production sticky scheduler is configured
    And entity gate deadline is configured as "20s"
    And a 3 node nervix cluster is started
    And Kafka topic "phases_in_{{test_id}}" exists with 1 partitions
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
      CREATE SCHEMA phase_event ( event_id STRING, sequence I64 );
      CREATE WIRE JSON SCHEMA phase_wire MODE STRICT ( event_id string, sequence integer );
      CREATE WIRE JSON CODEC phase_codec FROM WIRE SCHEMA phase_wire TO SCHEMA phase_event;
      CREATE RELAY fed SCHEMA phase_event UNPARAMETRIZED;
      CREATE RELAY copied SCHEMA phase_event UNPARAMETRIZED;
      CREATE RELAY passed SCHEMA phase_event UNPARAMETRIZED;
      CREATE RELAY delivered SCHEMA phase_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT phases_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR phases_source
        FROM phases_kafka TOPIC 'phases_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'phases_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING phase_codec
        TO fed INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION copy FROM fed UNPARAMETRIZED TO copied INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION stay FROM fed UNPARAMETRIZED TO passed INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION deliver FROM passed UNPARAMETRIZED TO delivered INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION delivered_seen TO delivered;
      """
    When Kafka message is published to topic "phases_in_{{test_id}}"
      """
      {"event_id":"before","sequence":1}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"before"
      """
    And within "30s" Kafka consumer group "phases_group_{{test_id}}" next offset for topic "phases_in_{{test_id}}" partition 0 is "at least 1"
    # The next record waits on the relay the moved ingestor writes while the relocation engages.
    Given relay owner fan-out of relay "fed" in domain "{{domain}}" is paused before dispatch
    When Kafka message is published to topic "phases_in_{{test_id}}"
      """
      {"event_id":"in_flight","sequence":2}
      """
    Then the relay owner fan-out pause of relay "fed" in domain "{{domain}}" is reached
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      RELOCATE INGESTOR phases_source, JUNCTION copy, JUNCTION deliver ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When the relay owner fan-out pause of relay "fed" in domain "{{domain}}" is released
    And the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      onto node 'node-2'
      """
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"in_flight"
      """
    And within "30s" Kafka consumer group "phases_group_{{test_id}}" next offset for topic "phases_in_{{test_id}}" partition 0 is "at least 2"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=deliver owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=stay owner=node-1
      """
    When Kafka message is published to topic "phases_in_{{test_id}}"
      """
      {"event_id":"after","sequence":3}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"after"
      """
    And within "30s" Kafka consumer group "phases_group_{{test_id}}" next offset for topic "phases_in_{{test_id}}" partition 0 is "at least 3"

  Scenario: A corridor selection moves every covered runtime node in one relocation
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA corridor_event ( id I64 );
      CREATE RELAY corridor_input SCHEMA corridor_event UNPARAMETRIZED;
      CREATE RELAY corridor_stage_one SCHEMA corridor_event UNPARAMETRIZED;
      CREATE RELAY corridor_stage_two SCHEMA corridor_event UNPARAMETRIZED;
      CREATE RELAY corridor_output SCHEMA corridor_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM corridor_input UNPARAMETRIZED
        TO corridor_stage_one INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_middle FROM corridor_stage_one UNPARAMETRIZED
        TO corridor_stage_two INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_bypass FROM corridor_stage_one UNPARAMETRIZED
        TO corridor_stage_two INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM corridor_stage_two UNPARAMETRIZED
        TO corridor_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      RELOCATE FROM JUNCTION corridor_source TO JUNCTION corridor_emitter
        ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 6 of 6 execution unit(s) onto node 'node-2'
      """
    And the last command output contains
      """
      coverage:
      - junction corridor_source -> junction corridor_emitter connected=yes covered=6
      """
    And the last command output contains
      """
      - kind=junction name=corridor_bypass group=1 strategy=ignore reason=selected owner=node-1 moves=yes
      """
    And the last command output contains
      """
      - kind=relay name=corridor_stage_two group=6 strategy=ignore reason=selected owner=node-1 moves=yes
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=corridor_middle owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=corridor_stage_one owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=corridor_input owner=node-1
      """
    When these Plexus commands fail with "relocation covers no runtime node: no FROM/TO pair is connected"
      """
      RELOCATE FROM JUNCTION corridor_emitter TO JUNCTION corridor_source
        ONTO NODE node-3 IGNORE PREFERENCES;
      """
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE RELOCATION FROM JUNCTION corridor_source, JUNCTION corridor_emitter
        TO JUNCTION corridor_emitter
        ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      - junction corridor_source -> junction corridor_emitter connected=yes covered=6
      - junction corridor_emitter -> junction corridor_emitter connected=no covered=0
      """

  Scenario: A hard colocation group moves whole under either preference strategy
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA group_event ( id I64 );
      CREATE RELAY group_input SCHEMA group_event UNPARAMETRIZED;
      CREATE RELAY group_middle SCHEMA group_event UNPARAMETRIZED;
      CREATE RELAY group_output SCHEMA group_event UNPARAMETRIZED;
      CREATE JUNCTION group_head FROM group_input UNPARAMETRIZED
        TO group_middle INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION group_tail FROM group_middle UNPARAMETRIZED
        TO group_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_group FROM group_head TO group_tail REQUIRE COLOCATION;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      RELOCATE JUNCTION group_head ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 3 of 3 execution unit(s) onto node 'node-2'
      """
    And the last command output contains
      """
      - kind=junction name=group_head group=1 strategy=ignore reason=selected owner=node-1 moves=yes
      """
    And the last command output contains
      """
      - kind=junction name=group_tail group=1 strategy=ignore reason=required owner=node-1 moves=yes
      """
    And the last command output contains
      """
      - kind=relay name=group_middle group=1 strategy=ignore reason=required owner=node-1 moves=yes
      """
    When these Plexus commands fail with "conflicting preference strategies for hard group [junction group_head, junction group_tail, relay group_middle]"
      """
      RELOCATE JUNCTION group_head ONTO NODE node-3 FOLLOW PREFERENCES
        FOR JUNCTION group_head IGNORE PREFERENCES
        FOR JUNCTION group_tail FOLLOW PREFERENCES;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      RELOCATE JUNCTION group_tail ONTO NODE node-3 FOLLOW PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=group_head owner=node-3
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=group_tail owner=node-3
      """

  Scenario: Preferences shape the unit and follow the statement default
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA chain_event ( id I64 );
      CREATE RELAY chain_input SCHEMA chain_event UNPARAMETRIZED;
      CREATE RELAY chain_first SCHEMA chain_event UNPARAMETRIZED;
      CREATE RELAY chain_second SCHEMA chain_event UNPARAMETRIZED;
      CREATE RELAY chain_third SCHEMA chain_event UNPARAMETRIZED;
      CREATE JUNCTION chain_head FROM chain_input UNPARAMETRIZED
        TO chain_first INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION chain_partner FROM chain_first UNPARAMETRIZED
        TO chain_second INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION chain_distant FROM chain_second UNPARAMETRIZED
        TO chain_third INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT prefer_first FROM chain_head TO chain_partner PREFER COLOCATION RANK 1;
      CREATE PLACEMENT prefer_second FROM chain_partner TO chain_distant PREFER COLOCATION RANK 1;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      DESCRIBE RELOCATION JUNCTION chain_head ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      - kind=junction name=chain_head group=1 strategy=follow reason=selected owner=node-1 moves=yes
      """
    And the last command output contains
      """
      - kind=junction name=chain_partner group=3 strategy=follow reason=preferred owner=node-1 moves=yes
      """
    And the last command output contains
      """
      - kind=relay name=chain_first group=2 strategy=follow reason=preferred owner=node-1 moves=yes
      """
    And the last command output contains
      """
      - kind=junction name=chain_distant group=5 strategy=follow reason=preferred owner=node-1 moves=yes
      """
    And the last command output contains
      """
      - kind=relay name=chain_second group=4 strategy=follow reason=preferred owner=node-1 moves=yes
      """
    And the last command output contains
      """
      unsatisfied preferences: 0
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE RELOCATION JUNCTION chain_head ONTO NODE node-2 FOLLOW PREFERENCES
        FOR JUNCTION chain_partner IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      - kind=junction name=chain_partner group=3 strategy=ignore reason=preferred owner=node-1 moves=yes
      """
    And the last command output does not contain
      """
      name=chain_distant
      """
    And the last command output contains
      """
      unsatisfied preferences: 1
      - prefer colocation chain_partner <-> chain_second (prefer_second)
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE RELOCATION JUNCTION chain_head ONTO NODE node-2 IGNORE PREFERENCES
        FOR JUNCTION chain_head FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      - kind=junction name=chain_head group=1 strategy=follow reason=selected owner=node-1 moves=yes
      """
    And the last command output contains
      """
      - kind=relay name=chain_first group=2 strategy=ignore reason=preferred owner=node-1 moves=yes
      """
    And the last command output does not contain
      """
      name=chain_distant
      """
    When these Plexus commands fail with "junction 'chain_distant' is not part of the relocation"
      """
      RELOCATE JUNCTION chain_head ONTO NODE node-2 IGNORE PREFERENCES
        FOR JUNCTION chain_distant FOLLOW PREFERENCES;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION chain_head ONTO NODE node-2 FOLLOW PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=chain_distant owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=chain_partner owner=node-2
      """

  Scenario: A separation partner is held out of the unit and reported when it owns the destination
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA split_event ( id I64 );
      CREATE RELAY split_input SCHEMA split_event UNPARAMETRIZED;
      CREATE RELAY split_first SCHEMA split_event UNPARAMETRIZED;
      CREATE RELAY split_second SCHEMA split_event UNPARAMETRIZED;
      CREATE JUNCTION split_head FROM split_input UNPARAMETRIZED
        TO split_first INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION split_partner FROM split_first UNPARAMETRIZED
        TO split_second INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT prefer_split FROM split_head TO split_partner PREFER COLOCATION RANK 2;
      CREATE PLACEMENT spread_split FROM split_head TO split_partner SUGGEST SEPARATION RANK 1;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      RELOCATE JUNCTION split_head ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """
    And the last command output does not contain
      """
      name=split_partner
      """
    And the last command output contains
      """
      unsatisfied preferences: 0
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE RELOCATION JUNCTION split_partner ONTO NODE node-1 FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      unsatisfied preferences: 1
      - suggest separation split_first <-> split_partner (spread_split)
      """

  Scenario: A described plan matches the plan the relocation executes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA plan_event ( id I64 );
      CREATE RELAY plan_input SCHEMA plan_event UNPARAMETRIZED;
      CREATE RELAY plan_output SCHEMA plan_event UNPARAMETRIZED;
      CREATE JUNCTION plan_route FROM plan_input UNPARAMETRIZED
        TO plan_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      DESCRIBE RELOCATION JUNCTION plan_route ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      relocation onto node 'node-2'
      """
    Then the last command output is saved as the relocation plan
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=plan_route owner=node-1
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      RELOCATE JUNCTION plan_route ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the last command output contains the saved relocation plan

  Scenario: A selection already on the destination reports a dynamic plan and writes nothing
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA noop_event ( id I64 );
      CREATE RELAY noop_input SCHEMA noop_event UNPARAMETRIZED;
      CREATE RELAY noop_output SCHEMA noop_event UNPARAMETRIZED;
      CREATE JUNCTION noop_route FROM noop_input UNPARAMETRIZED
        TO noop_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      RELOCATE JUNCTION noop_route ONTO NODE node-1 FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 0 of 1 execution unit(s) onto node 'node-1'
      relocation onto node 'node-1'
      quiesce level: DYNAMIC
      gated relays: -
      unit:
      - kind=junction name=noop_route group=1 strategy=follow reason=selected owner=node-1 moves=no replicas=-
      unsatisfied preferences: 0
      """
    And the last command output does not contain
      """
      hold duration:
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=noop_route owner=node-1
      """

  Scenario: Invalid relocations are rejected without touching the schedule
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reject_event ( id I64 );
      CREATE WIRE JSON SCHEMA reject_event_wire MODE STRICT ( id integer );
      CREATE WIRE JSON CODEC reject_event_codec
        FROM WIRE SCHEMA reject_event_wire
        TO SCHEMA reject_event;
      CREATE RELAY reject_input SCHEMA reject_event UNPARAMETRIZED;
      CREATE RELAY reject_output SCHEMA reject_event UNPARAMETRIZED;
      CREATE VHOST edge reject-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reject_ingress ON edge PATH '/reject';
      CREATE HTTP ENDPOINT INGESTOR listener_ingestor
        FROM reject_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reject_event_codec
        TO reject_input INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION reject_route FROM reject_input UNPARAMETRIZED
        TO reject_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands fail with "junction 'missing_route' does not exist in domain '{{domain}}'"
      """
      RELOCATE JUNCTION missing_route ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    And these Plexus commands fail with "ingestor 'listener_ingestor' cannot be relocated: server-listener ingestors execute on every cluster node"
      """
      RELOCATE INGESTOR listener_ingestor ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    And these Plexus commands fail with "node 'node-9' is not a raft member"
      """
      RELOCATE JUNCTION reject_route ONTO NODE node-9 FOLLOW PREFERENCES;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-3;
      """
    And these Plexus commands fail with "node 'node-3' is cordoned"
      """
      RELOCATE JUNCTION reject_route ONTO NODE node-3 FOLLOW PREFERENCES;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      BEGIN;
      """
    And these Plexus commands fail on the active session
      """
      RELOCATE JUNCTION reject_route ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the last command error contains
      """
      RELOCATE cannot be queued in a transaction
      """
    When these Plexus commands fail on the active session
      """
      DESCRIBE RELOCATION JUNCTION reject_route ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the last command error contains
      """
      DESCRIBE cannot be queued in a transaction
      """
    When these Plexus commands are executed on the active session
      """
      REVERT;
      """
    And node "node-3" is stopped
    Then within "60s" these Plexus commands on node "node-1" eventually fail with "is not a live raft voter"
      """
      RELOCATE JUNCTION reject_route ONTO NODE node-3 FOLLOW PREFERENCES;
      """

  Scenario: A runtime node is relocated again after failover reassigns it
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports leader "node-1"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-1;
      CORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA failover_event ( id I64 );
      CREATE WIRE JSON SCHEMA failover_event_wire MODE STRICT ( id integer );
      CREATE WIRE JSON CODEC failover_event_codec
        FROM WIRE SCHEMA failover_event_wire
        TO SCHEMA failover_event;
      CREATE RELAY failover_input SCHEMA failover_event UNPARAMETRIZED;
      CREATE RELAY failover_output SCHEMA failover_event UNPARAMETRIZED;
      CREATE VHOST edge failover-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT failover_ingress ON edge PATH '/failover';
      CREATE HTTP ENDPOINT INGESTOR failover_ingestor
        FROM failover_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING failover_event_codec
        TO failover_input INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION failover_route FROM failover_input UNPARAMETRIZED
        TO failover_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      UNCORDON NODE node-2;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=failover_route owner=node-3
      """
    And the last cluster status owner for scheduled "junction" "failover_route" is saved as placeholder "failover_owner"
    When application health responses from node "node-3" fail
    Then node "node-1" eventually reports status containing "raft member 'node-3' is marked unavailable by application health"
    And within "60s" node "node-1" eventually reports scheduled "junction" "failover_route" owner different from placeholder "failover_owner"
    When these Plexus commands are executed through the client on node "node-1"
      """
      RELOCATE JUNCTION failover_route ONTO NODE node-2 FOLLOW PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=failover_route owner=node-2
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION failover_seen TO failover_output;
      """
    Then node "node-1" eventually accepts http traffic for host "failover-{{test_id}}.example.com" path "/failover"
      """
      {"id":41}
      """
    And within "20s" the relay subscription receives a payload
      """
      "id":41
      """

  Scenario: Relocating onto an existing replica promotes it and demotes the former owner
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "promote_events_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE SCHEMA promote_event ( tenant STRING, id I64, source STRING );
      CREATE WIRE JSON SCHEMA promote_event_wire MODE STRICT (
        tenant string,
        id integer,
        source string
      );
      CREATE WIRE JSON CODEC promote_event_codec
        FROM WIRE SCHEMA promote_event_wire
        TO SCHEMA promote_event;
      CREATE SCHEMA promote_tenant ( tenant STRING );
      CREATE PARAMETRIZER promote_by_tenant SCHEMA promote_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY promote_output SCHEMA promote_event PARAMETRIZED BY promote_by_tenant;
      CREATE KAFKA CLIENT promote_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR promote_ingestor
        FROM promote_kafka TOPIC 'promote_events_{{test_id}}'
          OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 500ms
        ON QUIESCE SUSPEND DECODE USING promote_event_codec
        TIMESTAMP NOW
        TO promote_output INHERIT ALL
        PARAMETRIZED BY promote_by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "promote_ingestor" is saved as placeholder "promote_owner"
    And the first replica for scheduled "ingestor" "promote_ingestor" in the last cluster status is saved as placeholder "promote_replica"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION promote_seen TO promote_output;
      """
    When Kafka message is published to topic "promote_events_{{test_id}}"
      """
      {"tenant":"acme","id":1,"source":"before-acme"}
      """
    And Kafka message is published to topic "promote_events_{{test_id}}"
      """
      {"tenant":"beta","id":2,"source":"before-beta"}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "tenant":"acme" | "id":1 | "source":"before-acme"
      key={"tenant":"beta"} | "tenant":"beta" | "id":2 | "source":"before-beta"
      """
    When these Plexus commands are executed on the active session
      """
      RELOCATE INGESTOR promote_ingestor ONTO NODE {{promote_replica}} IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      - kind=ingestor name=promote_ingestor unit=instance:0 group=1 strategy=ignore reason=selected owner={{promote_owner}} moves=yes replicas={{promote_owner}} promoted_replica=yes
      """
    Then within "20s" node "node-1" eventually reports scheduled "ingestor" "promote_ingestor" owner equals placeholder "promote_replica"
    When Kafka message is published to topic "promote_events_{{test_id}}"
      """
      {"tenant":"beta","id":3,"source":"after-beta"}
      """
    And Kafka message is published to topic "promote_events_{{test_id}}"
      """
      {"tenant":"acme","id":4,"source":"after-acme"}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "id":3 | "source":"after-beta"
      key={"tenant":"acme"} | "tenant":"acme" | "id":4 | "source":"after-acme"
      """
    And the relay subscription does not receive a payload within "1s"

  Scenario: A relocation and a drain of the same domain are mutually exclusive
    Given entity gate deadline is configured as "60s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA exclusive_event ( id I64 );
      CREATE RELAY exclusive_input SCHEMA exclusive_event UNPARAMETRIZED;
      CREATE RELAY exclusive_output SCHEMA exclusive_event UNPARAMETRIZED;
      CREATE JUNCTION exclusive_route FROM exclusive_input UNPARAMETRIZED
        TO exclusive_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION exclusive_route ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When these Plexus commands fail with "domain '{{domain}}' mutation is owned by command"
      """
      ALTER RELAY exclusive_output SET CAPACITY 32;
      """
    And these Plexus commands fail with "domain '{{domain}}' mutation is owned by command"
      """
      RELOCATE JUNCTION exclusive_route ONTO NODE node-3 FOLLOW PREFERENCES;
      """
    And the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """

  Scenario: A relocation whose commit a leader with a lapsed lease refuses completes under its execution reference
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus statements are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA lease_event ( id I64 );
      CREATE RELAY lease_input SCHEMA lease_event UNPARAMETRIZED;
      CREATE RELAY lease_output SCHEMA lease_event UNPARAMETRIZED;
      CREATE JUNCTION lease_route FROM lease_input UNPARAMETRIZED
        TO lease_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus statements are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Given the leader refuses the next relocation commit in domain "{{domain}}" as a leader whose lease lapsed
    When these Plexus statements are executed on the leader node
      """
      RELOCATE JUNCTION lease_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the refusal of the relocation commit in domain "{{domain}}" was delivered
    And the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """
    When these Plexus statements are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=lease_route owner=node-2
      """

  @planned-handoff-timeout
  Scenario: A unit that cannot drain aborts whole and succeeds after the stall clears
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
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
      CREATE SCHEMA abort_event ( seq I64 );
      CREATE WIRE JSON SCHEMA abort_event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC abort_event_codec
        FROM WIRE SCHEMA abort_event_wire
        TO SCHEMA abort_event;
      CREATE RELAY abort_input SCHEMA abort_event UNPARAMETRIZED;
      CREATE RELAY abort_staged SCHEMA abort_event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge abort-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT abort_ingress ON edge PATH '/abort';
      CREATE HTTP ENDPOINT INGESTOR abort_ingestor
        FROM abort_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING abort_event_codec
        TO abort_input INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION abort_route FROM abort_input UNPARAMETRIZED
        TO abort_staged INHERIT ALL FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT abort_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER stalled_emitter FROM abort_staged
        TO abort_sink MODE NO ACK RETRY POLICY BACKOFF 10ms MAX 100ms
          ENCODE USING abort_event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And emitter "stalled_emitter" enters stall mode
    And http payload is posted to node "node-1" with host "abort-{{test_id}}.example.com" path "/abort"
      """
      {"seq":1}
      """
    Then within "10s" DESCRIBE EMITTER "stalled_emitter" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    Given the next pending entity drain in domain "{{domain}}" is forced to time out
    When these Plexus commands fail with "timed out draining domain"
      """
      RELOCATE FROM JUNCTION abort_route TO EMITTER stalled_emitter
        ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=abort_route owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=stalled_emitter owner=node-1
      """
    Given client "operator" is connected to the leader node
    And the next entity drain waiting for an emitter in domain "{{domain}}" is observed
    When client "operator" begins executing these Plexus commands in the background
      """
      RELOCATE FROM JUNCTION abort_route TO EMITTER stalled_emitter
        ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the entity drain waiting for an emitter in domain "{{domain}}" is observed
    When emitter "stalled_emitter" leaves stall mode
    Then within "15s" the background Plexus execution succeeds after the release
    And the observed broker receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=emitter name=stalled_emitter owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=abort_route owner=node-2
      """
    When http payload is posted to node "node-1" with host "abort-{{test_id}}.example.com" path "/abort"
      """
      {"seq":2}
      """
    Then the observed broker receives a payload
      """
      "seq":2
      """

  Scenario: Runtime nodes outside the unit keep their state through a relocation
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA wait_event ( id I64, source STRING );
      CREATE WIRE JSON SCHEMA wait_event_wire MODE STRICT ( id integer, source string );
      CREATE WIRE JSON CODEC wait_event_codec
        FROM WIRE SCHEMA wait_event_wire
        TO SCHEMA wait_event;
      CREATE RELAY untouched_state SCHEMA wait_event UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY untouched_input SCHEMA wait_event UNPARAMETRIZED;
      CREATE RELAY untouched_output SCHEMA wait_event UNPARAMETRIZED;
      CREATE RELAY moved_input SCHEMA wait_event UNPARAMETRIZED;
      CREATE RELAY moved_output SCHEMA wait_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT wait_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR event_ingestor
        FROM wait_kafka TOPIC 'untouched_events_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_untouched_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 500ms
        ON QUIESCE SUSPEND DECODE USING wait_event_codec
        TO untouched_input INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR state_ingestor
        FROM wait_kafka TOPIC 'untouched_state_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_untouched_state_{{test_id}}' START AT EARLIEST
          MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING wait_event_codec
        TO untouched_state INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION untouched_waiter FROM untouched_input UNPARAMETRIZED
        USING MATERIALIZED STATE untouched_state REQUIRED WAIT
        TO untouched_output INHERIT ALL
        SET source = relay_state.untouched_state.source
        FLUSH IMMEDIATE;
      CREATE JUNCTION moved_route FROM moved_input UNPARAMETRIZED
        TO moved_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION untouched_output_seen TO untouched_output;
      """
    And Kafka message is published to topic "untouched_events_{{test_id}}"
      """
      {"id":7,"source":"input"}
      """
    Then the relay subscription does not receive a payload within "5s"
    When these Plexus commands are executed on the active session
      """
      RELOCATE JUNCTION moved_route ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """
    And the relay subscription does not receive a payload within "2s"
    When Kafka message is published to topic "untouched_state_{{test_id}}"
      """
      {"id":7,"source":"state"}
      """
    Then within "20s" the relay subscription receives a payload
      """
      {"id":7,"source":"state"}
      """

  Scenario: A relocated assignment survives reconciliation, a dynamic alteration and a restart
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE SCHEMA durable_event ( seq I64 );
      CREATE RELAY durable_input SCHEMA durable_event UNPARAMETRIZED;
      CREATE RELAY durable_output SCHEMA durable_event UNPARAMETRIZED;
      CREATE JUNCTION durable_route FROM durable_input UNPARAMETRIZED
        TO durable_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      RELOCATE JUNCTION durable_route ONTO NODE node-2 FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "durable_route" is saved as placeholder "relocated_owner"
    And for "5s" node "node-1" keeps reporting scheduled "junction" "durable_route" owner equal to placeholder "relocated_owner"
    When these Plexus commands are executed through the client on node "node-1"
      """
      ALTER RELAY durable_output SET CAPACITY 32;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      STOP;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=durable_route owner=node-2
      """
    And for "3s" node "node-1" keeps reporting scheduled "junction" "durable_route" owner equal to placeholder "relocated_owner"

  Scenario: Relocating a materialized relay moves it and keeps its readers running
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "relay_state_{{test_id}}" exists with 1 partitions
    And Kafka topic "relay_reader_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA state_event ( tenant STRING, id I64, source STRING );
      CREATE WIRE JSON SCHEMA state_event_wire MODE STRICT (
        tenant string,
        id integer,
        source string
      );
      CREATE WIRE JSON CODEC state_event_codec
        FROM WIRE SCHEMA state_event_wire
        TO SCHEMA state_event;
      CREATE SCHEMA state_tenant ( tenant STRING );
      CREATE PARAMETRIZER state_by_tenant SCHEMA state_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY moving_state SCHEMA state_event PARAMETRIZED BY state_by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY reader_input SCHEMA state_event PARAMETRIZED BY state_by_tenant;
      CREATE RELAY reader_output SCHEMA state_event PARAMETRIZED BY state_by_tenant;
      CREATE KAFKA CLIENT state_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR state_ingestor
        FROM state_kafka TOPIC 'relay_state_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_relay_state_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 500ms
        ON QUIESCE SUSPEND DECODE USING state_event_codec
        TO moving_state INHERIT ALL PARAMETRIZED BY state_by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR reader_ingestor
        FROM state_kafka TOPIC 'relay_reader_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_relay_reader_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 500ms
        ON QUIESCE SUSPEND DECODE USING state_event_codec
        TO reader_input INHERIT ALL PARAMETRIZED BY state_by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION state_reader FROM reader_input PARAMETRIZED BY state_by_tenant
        USING MATERIALIZED STATE moving_state REQUIRED WAIT
        TO reader_output INHERIT ALL
        SET source = relay_state.moving_state.source
        FLUSH IMMEDIATE;
      START;
      DESCRIBE RELAY moving_state;
      """
    Then the last command output owner is saved as placeholder "state_owner"
    And the first replica in the last command output is saved as placeholder "state_replica"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION reader_output_seen TO reader_output;
      """
    And Kafka message is published to topic "relay_state_{{test_id}}"
      """
      {"tenant":"acme","id":1,"source":"before-acme"}
      """
    And Kafka message is published to topic "relay_state_{{test_id}}"
      """
      {"tenant":"beta","id":2,"source":"before-beta"}
      """
    Then within "20s" node "{{state_owner}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":1,"source":"before-acme","tenant":"acme"}}
      """
    And within "20s" node "{{state_owner}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"id":2,"source":"before-beta","tenant":"beta"}}
      """
    And within "20s" node "{{state_replica}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":1,"source":"before-acme","tenant":"acme"}}
      """
    And within "20s" node "{{state_replica}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"id":2,"source":"before-beta","tenant":"beta"}}
      """
    When Kafka message is published to topic "relay_reader_{{test_id}}"
      """
      {"tenant":"acme","id":11,"source":"ignored-acme"}
      """
    And Kafka message is published to topic "relay_reader_{{test_id}}"
      """
      {"tenant":"beta","id":12,"source":"ignored-beta"}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "tenant":"acme" | "id":11 | "source":"before-acme"
      key={"tenant":"beta"} | "tenant":"beta" | "id":12 | "source":"before-beta"
      """
    When these Plexus commands are executed on the active session
      """
      RELOCATE RELAY moving_state ONTO NODE {{state_replica}} IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      - kind=relay name=moving_state group=1 strategy=ignore reason=selected owner={{state_owner}} moves=yes replicas={{state_owner}} promoted_replica=yes
      """
    When these Plexus commands are executed on the active session
      """
      DESCRIBE RELAY moving_state;
      """
    Then the last command output owner equals placeholder "state_replica"
    And the last command output contains
      """
      replicas: {{state_owner}}
      """
    Then within "20s" node "{{state_replica}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":1,"source":"before-acme","tenant":"acme"}}
      """
    And within "20s" node "{{state_replica}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"id":2,"source":"before-beta","tenant":"beta"}}
      """
    When Kafka message is published to topic "relay_reader_{{test_id}}"
      """
      {"tenant":"beta","id":13,"source":"ignored-beta"}
      """
    And Kafka message is published to topic "relay_reader_{{test_id}}"
      """
      {"tenant":"acme","id":14,"source":"ignored-acme"}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "id":13 | "source":"before-beta"
      key={"tenant":"acme"} | "tenant":"acme" | "id":14 | "source":"before-acme"
      """
    When Kafka message is published to topic "relay_state_{{test_id}}"
      """
      {"tenant":"beta","id":3,"source":"after-beta"}
      """
    And Kafka message is published to topic "relay_state_{{test_id}}"
      """
      {"tenant":"acme","id":4,"source":"after-acme"}
      """
    Then within "20s" node "{{state_replica}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"id":3,"source":"after-beta","tenant":"beta"}}
      """
    And within "20s" node "{{state_replica}}" eventually reports materialized state for relay "moving_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"id":4,"source":"after-acme","tenant":"acme"}}
      """
    When Kafka message is published to topic "relay_reader_{{test_id}}"
      """
      {"tenant":"acme","id":15,"source":"ignored-acme"}
      """
    And Kafka message is published to topic "relay_reader_{{test_id}}"
      """
      {"tenant":"beta","id":16,"source":"ignored-beta"}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "tenant":"acme" | "id":15 | "source":"after-acme"
      key={"tenant":"beta"} | "tenant":"beta" | "id":16 | "source":"after-beta"
      """
