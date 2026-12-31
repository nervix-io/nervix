@state_table_changes
Feature: Deleting rows of a state table while the graph keeps running
  An operator removes a remembered deduplicator key or a relay's materialized record that is wrong,
  and nothing else: no message is refused, lost or repeated, and the reply says for every partition
  how many branches the statement examined and how many rows it removed. The statement runs outside
  transactions, which never wait for it. Whatever ends it early leaves the rows it did not reach.

  # Eta lies in partition 0 and gamma in partition 1. Both keep posting events, each with a copy the
  # deduplicator drops, and every post waits for the graph's acknowledgement.
  Scenario Outline: A deleted deduplicator key lets its next copy through in every branch and no other key, while events keep arriving, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE ACK MAX 64 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION unique_sub TO unique_events;
      START;
      """
    And these events are acknowledged within "60s" by node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":21234,"attempt":1}
      {"tenant":"gamma","txn_id":21234,"attempt":1}
      {"tenant":"eta","txn_id":777,"attempt":1}
      {"tenant":"gamma","txn_id":777,"attempt":1}
      """
    And tenants "eta, gamma" begin posting events, each with a copy, to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
    Given client "operator" is connected to node "node-1"
    When client "operator" executes these Plexus commands
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 21234;
      """
    Then the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    And the last command output contains
      """
      deleted 2 rows of table 'keys' of deduplicator 'seen_txns' in 2 of 2 examined branches
      """
    When these events are acknowledged within "60s" by node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":21234,"attempt":2}
      {"tenant":"gamma","txn_id":21234,"attempt":2}
      {"tenant":"eta","txn_id":777,"attempt":2}
      {"tenant":"gamma","txn_id":777,"attempt":2}
      """
    When client "operator" executes these Plexus commands
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 21234;
      """
    Then the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When these events are acknowledged within "60s" by node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":21234,"attempt":3}
      {"tenant":"gamma","txn_id":21234,"attempt":3}
      {"tenant":"eta","txn_id":777,"attempt":3}
      {"tenant":"gamma","txn_id":777,"attempt":3}
      """
    When client "operator" executes these Plexus commands
      """
      DELETE RELAY incoming MATERIALIZED STATE record;
      """
    Then the typed state change report is
      """
      delete record of relay incoming
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When the tenants stop posting events
    Then within "60s" the relay subscription receives each posted event once and these events
      """
      {"tenant":"eta","txn_id":21234,"attempt":1}
      {"tenant":"gamma","txn_id":21234,"attempt":1}
      {"tenant":"eta","txn_id":777,"attempt":1}
      {"tenant":"gamma","txn_id":777,"attempt":1}
      {"tenant":"eta","txn_id":21234,"attempt":2}
      {"tenant":"gamma","txn_id":21234,"attempt":2}
      {"tenant":"eta","txn_id":21234,"attempt":3}
      {"tenant":"gamma","txn_id":21234,"attempt":3}
      """
    And the relay subscription does not receive a payload within "1s"
    And cluster observability metric "nervix_state_rows_changed_total" with labels eventually totals 4
      """
      domain="{{domain}}"
      table="keys"
      operation="delete"
      outcome="applied"
      """
    And cluster observability metric "nervix_state_rows_changed_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      table="record"
      operation="delete"
      outcome="applied"
      """
    When client "operator" executes these Plexus commands
      """
      DESCRIBE DEDUPLICATOR seen_txns;
      """
    Then the last command output contains
      """
      state_rows_changed_total table=keys operation=delete outcome=applied
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A deleted record leaves its branch without one until the next record arrives across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE SCHEMA event ( tenant STRING, txn_id I64 );
      CREATE SCHEMA priced ( tenant STRING, txn_id I64, tier STRING, reader STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY priced_events SCHEMA priced PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION waits_for_profile FROM incoming PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED WAIT
        TO priced_events INHERIT ALL SET tier = relay_state.profiles.tier, reader = 'waits'
        FLUSH IMMEDIATE;
      CREATE JUNCTION skips_without_profile FROM incoming PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED SKIP
        TO priced_events INHERIT ALL SET tier = relay_state.profiles.tier, reader = 'skips'
        FLUSH IMMEDIATE;
      CREATE JUNCTION defaults_profile FROM incoming PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles DEFAULT { tenant = "unknown", tier = "standard" }
        TO priced_events INHERIT ALL SET tier = relay_state.profiles.tier, reader = 'defaults'
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION priced_sub TO priced_events;
      START;
      """
    And http payload is posted to node "node-1" with host "state-changes-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","tier":"wrong"}
      """
    And http payload is posted to node "node-1" with host "state-changes-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"gamma","tier":"gold"}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    Given client "operator" is connected to node "node-1"
    When client "operator" executes these Plexus commands
      """
      DELETE RELAY profiles MATERIALIZED STATE record WHERE state.tier = 'wrong';
      """
    Then the typed state change report is
      """
      delete record of relay profiles
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 0, rows 0, in flight 0
      """
    When http payload is posted to node "node-1" with host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1}
      """
    And http payload is posted to node "node-1" with host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","txn_id":2}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"eta"} payload={"reader":"defaults","tenant":"eta","tier":"standard","txn_id":1}
      key={"tenant":"gamma"} payload={"reader":"defaults","tenant":"gamma","tier":"gold","txn_id":2}
      key={"tenant":"gamma"} payload={"reader":"skips","tenant":"gamma","tier":"gold","txn_id":2}
      key={"tenant":"gamma"} payload={"reader":"waits","tenant":"gamma","tier":"gold","txn_id":2}
      """
    And the relay subscription does not receive a payload within "1s"
    When http payload is posted to node "node-1" with host "state-changes-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","tier":"silver"}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"eta"} payload={"reader":"waits","tenant":"eta","tier":"silver","txn_id":1}
      """
    When client "operator" executes these Plexus commands
      """
      DESCRIBE RELAY profiles;
      """
    Then the last command output contains
      """
      state_rows_changed_total table=record operation=delete outcome=applied
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Every statement here finishes partition 0, where eta lies, while partition 1, where gamma lies, is
  # held before its owner begins.
  Scenario Outline: A delete that is called off half way reports what it finished and leaves exactly the rest across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1,"attempt":1}
      {"tenant":"gamma","txn_id":1,"attempt":1}
      {"tenant":"eta","txn_id":2,"attempt":1}
      {"tenant":"gamma","txn_id":2,"attempt":1}
      {"tenant":"eta","txn_id":3,"attempt":1}
      {"tenant":"gamma","txn_id":3,"attempt":1}
      {"tenant":"eta","txn_id":4,"attempt":1}
      {"tenant":"gamma","txn_id":4,"attempt":1}
      """
    Given client "operator" is connected to node "node-1"
    And client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "seen_txns" hold 8 rows
    # Ctrl-C through a client.
    Given the state change of partition 1 of DEDUPLICATOR "seen_txns" is held
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 1;
      """
    Then the state change of partition 1 of DEDUPLICATOR "seen_txns" reaches its hold
    And cluster observability metric "nervix_state_rows_changed_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      table="keys"
      operation="delete"
      outcome="applied"
      """
    When the background state change is interrupted
    Then within "30s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: cancelled requested, examined 0, changed 0, rows 0, in flight 0
      """
    And the last command error contains
      """
      cancelled in 1 of 2 partitions: the client cancelled the statement
      """
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 1 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 1
      """
    And the last command output contains
      """
      "gamma"
      """
    And the last command output does not contain
      """
      "eta"
      """
    # Ctrl-C in the CLI, which reads the same report and fails the run.
    Given the state change of partition 1 of DEDUPLICATOR "seen_txns" is held
    When the CLI starts executing "DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 2;" on node "node-1"
    Then the state change of partition 1 of DEDUPLICATOR "seen_txns" reaches its hold
    And cluster observability metric "nervix_state_rows_changed_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      table="keys"
      operation="delete"
      outcome="applied"
      """
    When the started CLI receives Ctrl-C
    Then the started CLI exits with status 1 and prints "cancelled in 1 of 2 partitions: the client cancelled the statement"
    And the CLI exited with status 1 and printed "partition 0: deleted 1 row in 1 of 1 examined branch"
    And the CLI exited with status 1 and printed "partition 1: deleted 0 rows in 0 of 0 examined branches; cancelled: the client cancelled the statement"
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 2 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 1
      """
    And the last command output contains
      """
      "gamma"
      """
    And the last command output does not contain
      """
      "eta"
      """
    # A client that goes away: nobody reads a reply, and the held partition is given up.
    Given the state change of partition 1 of DEDUPLICATOR "seen_txns" is held
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 3;
      """
    Then the state change of partition 1 of DEDUPLICATOR "seen_txns" reaches its hold
    And cluster observability metric "nervix_state_rows_changed_total" with labels eventually totals 3
      """
      domain="{{domain}}"
      table="keys"
      operation="delete"
      outcome="applied"
      """
    When client "operator" drops the session of its background state change
    Then the held state change of partition 1 of DEDUPLICATOR "seen_txns" is given up
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 3 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 1
      """
    And the last command output contains
      """
      "gamma"
      """
    And the last command output does not contain
      """
      "eta"
      """
    # CANCEL AFTER, on the records of a relay.
    Given the state change of partition 1 of RELAY "incoming" is held
    When client "reader" submits this Plexus command request
      """
      DELETE RELAY incoming MATERIALIZED STATE record CANCEL AFTER 10s;
      """
    Then the typed state change report is
      """
      delete record of relay incoming
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: cancelled limit_passed, examined 0, changed 0, rows 0, in flight 0
      """
    And the last command error contains
      """
      cancelled in 1 of 2 partitions: the statement's CANCEL AFTER passed
      """
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY incoming MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "record"
      /rows = 1
      """
    And the last command output contains
      """
      "gamma"
      """
    And the last command output does not contain
      """
      "eta"
      """
    # A stopped domain runs no unit. The statement waits for them, and only what ends it does not.
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    When client "reader" submits this Plexus command request
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 4 CANCEL AFTER 2s;
      """
    Then the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: cancelled limit_passed, examined 0, changed 0, rows 0, in flight 0
      partition 1: cancelled limit_passed, examined 0, changed 0, rows 0, in flight 0
      """
    When client "reader" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 4;
      """
    Then the background state change is still running after "1s"
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    Then within "60s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 3
      """
    And the last command output contains
      """
      "gamma"
      """
    And the last command output does not contain
      """
      "eta"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An ALTER of the key commits while a delete runs and ends it, and a label does not, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1,"attempt":1}
      {"tenant":"gamma","txn_id":1,"attempt":1}
      {"tenant":"eta","txn_id":2,"attempt":1}
      {"tenant":"gamma","txn_id":2,"attempt":1}
      """
    Given client "operator" is connected to node "node-1"
    Then within "30s" client "operator" sees deduplicator "seen_txns" hold 4 rows
    # No transaction takes the statement as a step.
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      """
    And client "operator" submits this Plexus command request
      """
      DELETE DEDUPLICATOR seen_txns STATE keys;
      """
    Then the last command error contains
      """
      DELETE STATE cannot be queued in a transaction
      """
    And the last command carries no state change report
    When client "operator" executes these Plexus commands
      """
      REVERT;
      """
    When client "operator" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 4
      """
    # A label changes nothing about how the deduplicator runs.
    Given the state change of partition 1 of DEDUPLICATOR "seen_txns" is held
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 1;
      """
    Then the state change of partition 1 of DEDUPLICATOR "seen_txns" reaches its hold
    When these Plexus commands are executed on the leader node
      """
      SET LABELS ON DEDUPLICATOR seen_txns { 'owner' = 'payments' };
      """
    Then the background state change is still running after "1s"
    When the held state change of partition 1 of DEDUPLICATOR "seen_txns" is released
    Then within "30s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    # Another key is another deduplicator: the ALTER commits, and what was not reached is cancelled.
    Given the state change of partition 1 of DEDUPLICATOR "seen_txns" is held
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 2;
      """
    Then the state change of partition 1 of DEDUPLICATOR "seen_txns" reaches its hold
    And cluster observability metric "nervix_state_rows_changed_total" with labels eventually totals 3
      """
      domain="{{domain}}"
      table="keys"
      operation="delete"
      outcome="applied"
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER DEDUPLICATOR seen_txns SET DEDUPLICATE ON SCHEMA dedup_key SET txn_id = input.attempt;
      """
    Then within "30s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: cancelled target_changed, examined 0, changed 0, rows 0, in flight 0
      """
    And the last command error contains
      """
      cancelled in 1 of 2 partitions: the graph node was changed
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The console types the statement into its session as any other client sends it, and shows the
  # answer of each partition. A delete that was cut short names its cause and claims no missing one.
  Scenario Outline: The web console shows what a delete did in each partition across <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE ACK MAX 32 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are acknowledged within "60s" by node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1,"attempt":1}
      {"tenant":"gamma","txn_id":1,"attempt":1}
      {"tenant":"gamma","txn_id":2,"attempt":1}
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".prompt-row" contains "{{domain}}"
    When selector ".prompt-row input" is filled with "DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 1;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "deleted 2 rows of table 'keys' of deduplicator 'seen_txns' in 2 of 2 examined branches"
    And selector ".terminal" contains "partition 0: deleted 1 row in 1 of 1 examined branch"
    And selector ".terminal" contains "partition 1: deleted 1 row in 1 of 1 examined branch"
    When selector ".prompt-row input" is filled with "DELETE DEDUPLICATOR seen_txns STATE keys CANCEL AFTER 0s;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "error: cancelled in 2 of 2 partitions: the statement's CANCEL AFTER passed"
    And selector ".terminal" contains "partition 1: deleted 0 rows in 0 of 0 examined branches; cancelled: the statement's CANCEL AFTER passed"
    And selector ".terminal" does not contain "no diagnostics provided"
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "seen_txns" hold 1 rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A stop waits for the messages in motion, and a delete is none of them. The delete changes nothing
  # in a domain that is stopped, and goes on with the keys the domain saved once it runs again.
  Scenario Outline: A domain that stops during a delete stops at once, and the delete ends after the next start, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE ACK MAX 32 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are acknowledged within "60s" by node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1,"attempt":1}
      {"tenant":"gamma","txn_id":1,"attempt":1}
      {"tenant":"eta","txn_id":2,"attempt":1}
      {"tenant":"gamma","txn_id":2,"attempt":1}
      """
    Given client "operator" is connected to node "node-1"
    And client "reader" is connected to node "node-1"
    And the state change of partition 1 of DEDUPLICATOR "seen_txns" is held
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 1;
      """
    Then the state change of partition 1 of DEDUPLICATOR "seen_txns" reaches its hold
    And within "30s" client "reader" sees deduplicator "seen_txns" hold 3 rows
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And the held state change of partition 1 of DEDUPLICATOR "seen_txns" is given up
    And the background state change is still running after "2s"
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    Then within "60s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 1 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 0
      """
    And within "30s" client "reader" sees deduplicator "seen_txns" hold 2 rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A refused delete changes nothing, and a branch keeps every row when the condition fails on one, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SCHEMA summary ( samples I64 );
      CREATE SCHEMA matched ( tenant STRING, txn_id I64 );
      CREATE RELAY ordered_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY matched_events SCHEMA matched PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE REORDERER held_events FROM incoming
        BY SCHEMA dedup_key INHERIT txn_id
        MAX TIME 10m PARAMETRIZED BY by_tenant
        TO ordered_events INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE CORRELATOR match_events
        LEFT FROM incoming
        RIGHT FROM unique_events
        CORRELATE BY SCHEMA dedup_key
          LEFT INHERIT txn_id
          RIGHT SET txn_id = right.attempt
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO matched_events SET tenant = left.tenant, txn_id = left.txn_id
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR counted_events FROM incoming
        WIDTH 100 MESSAGES 1h DURATION STEP 100 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO summaries SET samples = COUNT(input.txn_id);
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":0,"attempt":-1}
      {"tenant":"eta","txn_id":5,"attempt":-1}
      {"tenant":"eta","txn_id":50,"attempt":-1}
      {"tenant":"gamma","txn_id":5,"attempt":-1}
      {"tenant":"gamma","txn_id":50,"attempt":-1}
      """
    Given client "operator" is connected to node "node-1"
    Then within "30s" client "operator" sees deduplicator "seen_txns" hold 5 rows
    And within "30s" client "operator" sees reorderer "held_events" hold 5 rows
    And within "30s" client "operator" sees window "counted_events" hold 5 rows
    # What waits to be sent is no state a statement removes.
    When client "operator" submits this Plexus command request
      """
      DELETE REORDERER held_events STATE pending;
      """
    Then the last command error contains
      """
      table 'pending' of reorderer 'held_events' does not accept DELETE
      """
    And the last command error contains
      """
      tables that accept DELETE: inferencer state, relay record, deduplicator keys
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      DELETE CORRELATOR match_events STATE left;
      """
    Then the last command error contains
      """
      table 'left' of correlator 'match_events' does not accept DELETE
      """
    And the last command error contains
      """
      tables that accept DELETE: inferencer state, relay record, deduplicator keys
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      DELETE CORRELATOR match_events STATE right;
      """
    Then the last command error contains
      """
      table 'right' of correlator 'match_events' does not accept DELETE
      """
    And the last command error contains
      """
      tables that accept DELETE: inferencer state, relay record, deduplicator keys
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      DELETE WINDOW PROCESSOR counted_events STATE rows;
      """
    Then the last command error contains
      """
      table 'rows' of window_processor 'counted_events' does not accept DELETE
      """
    And the last command error contains
      """
      tables that accept DELETE: inferencer state, relay record, deduplicator keys
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      DELETE WINDOW PROCESSOR counted_events STATE header;
      """
    Then the last command error contains
      """
      table 'header' of window_processor 'counted_events' does not accept DELETE
      """
    And the last command error contains
      """
      tables that accept DELETE: inferencer state, relay record, deduplicator keys
      """
    And the last command carries no state change report
    # Neither is a name nobody declared, nor a condition that is none.
    When client "operator" submits this Plexus command request
      """
      DELETE DEDUPLICATOR missing STATE keys;
      """
    Then the last command error contains
      """
      deduplicator 'missing' does not exist in this domain
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      DELETE DEDUPLICATOR seen_txns STATE rows;
      """
    Then the last command error contains
      """
      keys
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      DELETE RELAY unique_events MATERIALIZED STATE record;
      """
    Then the last command error contains
      """
      relay 'unique_events' keeps no materialized state
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.missing = 1;
      """
    Then the last command error contains
      """
      the condition of the statement is not valid
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 'five';
      """
    Then the last command error contains
      """
      the condition of the statement is not valid
      """
    And the last command carries no state change report
    When client "operator" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 5
      """
    When client "operator" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "pending"
      /rows = 5
      """
    # The condition divides by zero on one of eta's rows, so nothing says which of them it meant.
    When client "operator" submits this Plexus command request
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE 100 / state.txn_id > 10;
      """
    Then the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: failed condition_failed, examined 1, changed 0, rows 0, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      failed branch of partition 0: condition_failed
      """
    And the last command error contains
      """
      failed in 1 of 2 partitions: the condition could not be evaluated
      """
    When client "operator" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys WHERE 100 / state.txn_id > 10 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 1
      """
    And the last command output contains
      """
      "eta"
      """
    And the last command output does not contain
      """
      "gamma"
      """
    # A condition that names the branch reaches that branch alone, and none at all reaches every one.
    When client "operator" executes these Plexus commands
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE branch.tenant = 'eta';
      """
    Then the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 3, in flight 0
      partition 1: applied, examined 0, changed 0, rows 0, in flight 0
      """
    When client "operator" executes these Plexus commands
      """
      DELETE DEDUPLICATOR seen_txns STATE keys;
      """
    Then the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 0, rows 0, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When client "operator" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 0
      """
    And cluster observability metric "nervix_state_rows_changed_total" with labels eventually totals 5
      """
      domain="{{domain}}"
      table="keys"
      operation="delete"
      outcome="applied"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A partition that moves to another node during a delete is changed once, on its new node
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION unique_sub TO unique_events;
      START;
      RELOCATE DEDUPLICATOR seen_txns PARTITION 1 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY incoming PARTITION 1 ONTO NODE node-1 IGNORE PREFERENCES;
      """
    And these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1,"attempt":1}
      {"tenant":"gamma","txn_id":1,"attempt":1}
      {"tenant":"eta","txn_id":2,"attempt":1}
      {"tenant":"gamma","txn_id":2,"attempt":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"eta"} payload={"attempt":1,"tenant":"eta","txn_id":1}
      key={"tenant":"gamma"} payload={"attempt":1,"tenant":"gamma","txn_id":1}
      key={"tenant":"eta"} payload={"attempt":1,"tenant":"eta","txn_id":2}
      key={"tenant":"gamma"} payload={"attempt":1,"tenant":"gamma","txn_id":2}
      """
    Given client "operator" is connected to node "node-3"
    And the state change of partition 1 of DEDUPLICATOR "seen_txns" is held
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 1;
      """
    Then the state change of partition 1 of DEDUPLICATOR "seen_txns" reaches its hold
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR seen_txns PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the held state change of partition 1 of DEDUPLICATOR "seen_txns" is given up
    And within "60s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1,"attempt":2}
      {"tenant":"gamma","txn_id":1,"attempt":2}
      {"tenant":"eta","txn_id":2,"attempt":2}
      {"tenant":"gamma","txn_id":2,"attempt":2}
      {"tenant":"eta","txn_id":1,"attempt":3}
      {"tenant":"gamma","txn_id":1,"attempt":3}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"eta"} payload={"attempt":2,"tenant":"eta","txn_id":1}
      key={"tenant":"gamma"} payload={"attempt":2,"tenant":"gamma","txn_id":1}
      """
    And the relay subscription does not receive a payload within "1s"
    Given the state change of partition 1 of RELAY "incoming" is held
    When client "operator" begins this state change in the background
      """
      DELETE RELAY incoming MATERIALIZED STATE record;
      """
    Then the state change of partition 1 of RELAY "incoming" reaches its hold
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY incoming PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the held state change of partition 1 of RELAY "incoming" is given up
    And within "60s" the background state change ends
    And the typed state change report is
      """
      delete record of relay incoming
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY incoming MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "record"
      /rows = 0
      """

  # Under eight partitions beta moves from partition 1 to 5 and lambda from 2 to 6, while eta stays in
  # partition 0 and gamma in 1. A deduplicator moves a key when its next event arrives.
  Scenario Outline: Keys that move from 4 to 8 partitions during a delete are forgotten once, wherever they are, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR remembered FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1,"attempt":1}
      {"tenant":"gamma","txn_id":1,"attempt":1}
      {"tenant":"beta","txn_id":1,"attempt":1}
      {"tenant":"lambda","txn_id":1,"attempt":1}
      """
    Given client "operator" is connected to node "node-1"
    Then within "30s" client "operator" sees deduplicator "remembered" hold 4 rows
    Given the deduplicator key claim is paused before install and before forget
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      CREATE SUBSCRIPTION unique_sub TO unique_events;
      """
    And http payload is posted to node "node-1" with host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","txn_id":2,"attempt":1}
      """
    Then the deduplicator key claim reaches the install pause
    # Beta's key is on its way between two partitions, and the statement waits for it.
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR remembered STATE keys WHERE state.txn_id = 1;
      """
    Then the background state change is still running after "1s"
    When the deduplicator key claim's install pause is released
    Then within "30s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator remembered
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      partition 2: applied, examined 1, changed 1, rows 1, in flight 0
      partition 3: applied, examined 0, changed 0, rows 0, in flight 0
      partition 4: applied, examined 0, changed 0, rows 0, in flight 0
      partition 5: applied, examined 1, changed 1, rows 1, in flight 0
      partition 6: applied, examined 0, changed 0, rows 0, in flight 0
      partition 7: applied, examined 0, changed 0, rows 0, in flight 0
      """
    And the deduplicator key claim reaches the forget pause
    When the deduplicator key claim's forget pause is released
    And these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1,"attempt":2}
      {"tenant":"gamma","txn_id":1,"attempt":2}
      {"tenant":"beta","txn_id":1,"attempt":2}
      {"tenant":"lambda","txn_id":1,"attempt":2}
      {"tenant":"beta","txn_id":2,"attempt":2}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"beta"} payload={"attempt":1,"tenant":"beta","txn_id":2}
      key={"tenant":"eta"} payload={"attempt":2,"tenant":"eta","txn_id":1}
      key={"tenant":"gamma"} payload={"attempt":2,"tenant":"gamma","txn_id":1}
      key={"tenant":"beta"} payload={"attempt":2,"tenant":"beta","txn_id":1}
      key={"tenant":"lambda"} payload={"attempt":2,"tenant":"lambda","txn_id":1}
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The producer decides where a key lies when a parametrizer inherits its partitions from Kafka. Beta is
  # still written to its old place after the topic grew, and to its new one as well, so partitions 1 and 5
  # both keep rows of beta. Quiet is not written again, which keeps the change of the count open. Partition
  # 1 then starts anew on another node and no longer knows which of its keys were written since the change.
  # A delete still has to reach beta in both partitions.
  Scenario: A key that two partitions keep after their Kafka topic grew is forgotten in both
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "kept_twice_{{test_id}}" exists with 4 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'kept_twice_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR remembered FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION unique_sub TO unique_events;
      START;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 4
      external partitions: 4
      partition epoch: 1
      """
    And within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "kept_twice_{{test_id}}" partition 1
      """
      {"tenant":"beta","txn_id":1,"attempt":1}
      """
    And Kafka message is published to topic "kept_twice_{{test_id}}" partition 2
      """
      {"tenant":"quiet","txn_id":1,"attempt":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"beta"} payload={"attempt":1,"tenant":"beta","txn_id":1}
      key={"tenant":"quiet"} payload={"attempt":1,"tenant":"quiet","txn_id":1}
      """
    When Kafka topic "kept_twice_{{test_id}}" partition count is changed to 8
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 8
      external partitions: 8
      partition epoch: 2
      previous partitions: 4
      """
    And within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "kept_twice_{{test_id}}" partition 1
      """
      {"tenant":"beta","txn_id":2,"attempt":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"beta"} payload={"attempt":1,"tenant":"beta","txn_id":2}
      """
    # Partition 5 has never seen beta, so it lets transaction 1 through and remembers it as well.
    When Kafka message is published to topic "kept_twice_{{test_id}}" partition 5
      """
      {"tenant":"beta","txn_id":1,"attempt":2}
      """
    And Kafka message is published to topic "kept_twice_{{test_id}}" partition 5
      """
      {"tenant":"beta","txn_id":3,"attempt":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"beta"} payload={"attempt":2,"tenant":"beta","txn_id":1}
      key={"tenant":"beta"} payload={"attempt":1,"tenant":"beta","txn_id":3}
      """
    # Whichever node runs partition 1, one of the two moves takes it to another one.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR remembered PARTITION 1 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR remembered PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY incoming PARTITION 1 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY incoming PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    # A SHOW lists beta in partition 5 alone, and the delete reaches it in both.
    Given client "operator" is connected to node "node-3"
    Then within "60s" client "operator" sees deduplicator "remembered" hold 3 rows
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR remembered STATE keys WHERE state.txn_id = 1;
      """
    Then within "60s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator remembered
      partition 0: applied, examined 0, changed 0, rows 0, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      partition 2: applied, examined 1, changed 1, rows 1, in flight 0
      partition 3: applied, examined 0, changed 0, rows 0, in flight 0
      partition 4: applied, examined 0, changed 0, rows 0, in flight 0
      partition 5: applied, examined 1, changed 1, rows 1, in flight 0
      partition 6: applied, examined 0, changed 0, rows 0, in flight 0
      partition 7: applied, examined 0, changed 0, rows 0, in flight 0
      """
    When client "operator" begins this state change in the background
      """
      DELETE RELAY incoming MATERIALIZED STATE record WHERE branch.tenant = 'beta';
      """
    Then within "60s" the background state change ends
    And the typed state change report is
      """
      delete record of relay incoming
      partition 0: applied, examined 0, changed 0, rows 0, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      partition 2: applied, examined 0, changed 0, rows 0, in flight 0
      partition 3: applied, examined 0, changed 0, rows 0, in flight 0
      partition 4: applied, examined 0, changed 0, rows 0, in flight 0
      partition 5: applied, examined 1, changed 1, rows 1, in flight 0
      partition 6: applied, examined 0, changed 0, rows 0, in flight 0
      partition 7: applied, examined 0, changed 0, rows 0, in flight 0
      """
    And within "30s" client "operator" sees deduplicator "remembered" hold 1 rows
    # Each partition lets transaction 1 through again and still knows the other one.
    When Kafka message is published to topic "kept_twice_{{test_id}}" partition 5
      """
      {"tenant":"beta","txn_id":3,"attempt":2}
      """
    And Kafka message is published to topic "kept_twice_{{test_id}}" partition 5
      """
      {"tenant":"beta","txn_id":1,"attempt":3}
      """
    And Kafka message is published to topic "kept_twice_{{test_id}}" partition 1
      """
      {"tenant":"beta","txn_id":2,"attempt":2}
      """
    And Kafka message is published to topic "kept_twice_{{test_id}}" partition 1
      """
      {"tenant":"beta","txn_id":1,"attempt":4}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"beta"} payload={"attempt":3,"tenant":"beta","txn_id":1}
      key={"tenant":"beta"} payload={"attempt":4,"tenant":"beta","txn_id":1}
      """
    And the relay subscription does not receive a payload within "1s"
    # Quiet's next record ends the change of the count. From then on a SHOW lists beta in both partitions.
    When Kafka message is published to topic "kept_twice_{{test_id}}" partition 2
      """
      {"tenant":"quiet","txn_id":1,"attempt":2}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"quiet"} payload={"attempt":2,"tenant":"quiet","txn_id":1}
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    And within "30s" client "operator" sees deduplicator "remembered" hold 5 rows

  # Beta's records move from partition 1 to 5 as soon as the new count applies. One of them is held before
  # partition 1 gives it away, the other after that and before partition 5 stores it.
  Scenario Outline: A record that moves to another partition during a delete is dropped once and does not come back across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE SCHEMA event ( tenant STRING, txn_id I64 );
      CREATE SCHEMA priced ( tenant STRING, txn_id I64, tier STRING, reader STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY priced_events SCHEMA priced PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION waits_for_profile FROM incoming PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED WAIT
        TO priced_events INHERIT ALL SET tier = relay_state.profiles.tier, reader = 'waits'
        FLUSH IMMEDIATE;
      CREATE JUNCTION skips_without_profile FROM incoming PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED SKIP
        TO priced_events INHERIT ALL SET tier = relay_state.profiles.tier, reader = 'skips'
        FLUSH IMMEDIATE;
      CREATE JUNCTION defaults_profile FROM incoming PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles DEFAULT { tenant = "unknown", tier = "standard" }
        TO priced_events INHERIT ALL SET tier = relay_state.profiles.tier, reader = 'defaults'
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"wrong"}
      {"tenant":"gamma","tier":"gold"}
      """
    And these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","txn_id":1}
      {"tenant":"gamma","txn_id":1}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    And within "30s" a client of every node sees relay "incoming" hold 2 materialized rows
    Given client "operator" is connected to node "node-1"
    And the holder of a moved row of relay "incoming" pauses before handling it
    And the claimant of a moved row of relay "profiles" pauses before handling it
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      CREATE SUBSCRIPTION priced_sub TO priced_events;
      """
    Then the holder of a moved row of relay "incoming" reaches its pause
    And the claimant of a moved row of relay "profiles" reaches its pause
    # Partition 1 still has beta's event, and drops it before it can give it away.
    When client "operator" begins this state change in the background
      """
      DELETE RELAY incoming MATERIALIZED STATE record WHERE branch.tenant = 'beta';
      """
    Then within "30s" a client of every node sees relay "incoming" hold 1 materialized rows
    And the background state change is still running after "1s"
    When the holder of a moved row of relay "incoming" is released from its pause
    Then within "30s" the background state change ends
    And the typed state change report is
      """
      delete record of relay incoming
      partition 0: applied, examined 0, changed 0, rows 0, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      partition 2: applied, examined 0, changed 0, rows 0, in flight 0
      partition 3: applied, examined 0, changed 0, rows 0, in flight 0
      partition 4: applied, examined 0, changed 0, rows 0, in flight 0
      partition 5: applied, examined 0, changed 0, rows 0, in flight 0
      partition 6: applied, examined 0, changed 0, rows 0, in flight 0
      partition 7: applied, examined 0, changed 0, rows 0, in flight 0
      """
    # Partition 1 gave beta's profile away, so partition 5 drops it once it has it.
    When client "operator" begins this state change in the background
      """
      DELETE RELAY profiles MATERIALIZED STATE record WHERE state.tier = 'wrong';
      """
    Then the background state change is still running after "1s"
    When the claimant of a moved row of relay "profiles" is released from its pause
    Then within "30s" the background state change ends
    And the typed state change report is
      """
      delete record of relay profiles
      partition 0: applied, examined 0, changed 0, rows 0, in flight 0
      partition 1: applied, examined 1, changed 0, rows 0, in flight 0
      partition 2: applied, examined 0, changed 0, rows 0, in flight 0
      partition 3: applied, examined 0, changed 0, rows 0, in flight 0
      partition 4: applied, examined 0, changed 0, rows 0, in flight 0
      partition 5: applied, examined 1, changed 1, rows 1, in flight 0
      partition 6: applied, examined 0, changed 0, rows 0, in flight 0
      partition 7: applied, examined 0, changed 0, rows 0, in flight 0
      """
    When these events are posted to node "node-1" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","txn_id":2}
      {"tenant":"gamma","txn_id":3}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"beta"} payload={"reader":"defaults","tenant":"beta","tier":"standard","txn_id":2}
      key={"tenant":"gamma"} payload={"reader":"defaults","tenant":"gamma","tier":"gold","txn_id":3}
      key={"tenant":"gamma"} payload={"reader":"skips","tenant":"gamma","tier":"gold","txn_id":3}
      key={"tenant":"gamma"} payload={"reader":"waits","tenant":"gamma","tier":"gold","txn_id":3}
      """
    And the relay subscription does not receive a payload within "1s"
    And within "30s" a client of every node sees relay "incoming" hold 2 materialized rows
    And within "30s" a client of every node sees relay "profiles" hold 1 materialized rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A node that has not caught up yet deletes nothing, and the statement ends when it is called off
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "returning"
    When these Plexus commands are executed on the leader node
      """
      START;
      RELOCATE DEDUPLICATOR seen_txns ONTO NODE {{leader}} IGNORE PREFERENCES;
      """
    And these events are posted to node "{{leader}}" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1,"attempt":1}
      {"tenant":"gamma","txn_id":1,"attempt":1}
      """
    Given client "reader" is connected to node "{{leader}}"
    Then within "30s" client "reader" sees deduplicator "seen_txns" hold 2 rows
    When node "{{returning}}" is stopped
    And node "{{returning}}" is started while consensus connectivity is blocked
    Then node "{{returning}}" eventually reports interconnect to "{{leader}}" as "connected"
    Given client "operator" is connected to node "{{returning}}"
    When client "operator" submits this Plexus command request
      """
      DELETE DEDUPLICATOR seen_txns STATE keys CANCEL AFTER 2s;
      """
    Then the last command error contains
      """
      cancelled before anything was deleted: the statement's CANCEL AFTER passed
      """
    And the last command carries no state change report
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys;
      """
    Then the background state change is still running after "2s"
    When the background state change is interrupted
    Then within "30s" the background state change ends
    And the last command error contains
      """
      cancelled before anything was deleted: the client cancelled the statement
      """
    And the last command carries no state change report
    And within "30s" client "reader" sees deduplicator "seen_txns" hold 2 rows
    # Once it has caught up, the same node runs the statement on the rows the leader keeps.
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys;
      """
    And consensus connectivity for node "{{returning}}" is restored
    Then within "120s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """

  # One step of a delete takes at most 1,024 branches of a unit, so 1,100 tenants need two. No other
  # node may take the units of the node that turns off, so they stay saved on it. The first order of
  # "tenant-1" comes again after the first step deleted it. A delete that began the unit over would
  # forget it once more and would report only the rows it found then.
  Scenario: A node that is turned off during a delete says how far it came, and the delete ends once the node is back
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And graceful shutdown drain is enabled
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 2048 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE ACK MAX 64 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "other"
    When these Plexus commands are executed on the leader node
      """
      START;
      RELOCATE DEDUPLICATOR seen_txns ONTO NODE {{owner}} IGNORE PREFERENCES;
      CORDON NODE {{leader}};
      CORDON NODE {{other}};
      """
    And 1100 tenants each post transaction 1 to node "{{leader}}" host "state-changes-{{test_id}}.example.com" path "/events"
    Given client "reader" is connected to node "{{leader}}"
    And client "operator" is connected to node "{{leader}}"
    Given the state change of the only unit of DEDUPLICATOR "seen_txns" is held after its first page
    When client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_txns STATE keys;
      """
    Then the state change of the only unit of DEDUPLICATOR "seen_txns" reaches its hold
    And within "30s" client "reader" sees deduplicator "seen_txns" hold 76 rows
    When these events are acknowledged within "60s" by node "{{leader}}" host "state-changes-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"tenant-1","txn_id":1,"attempt":2}
      """
    Then within "30s" client "reader" sees deduplicator "seen_txns" hold 77 rows
    When node "{{owner}}" is gracefully stopped
    Then the last shutdown of node "{{owner}}" reports its moves "NowhereToMove"
    And the held state change of the only unit of DEDUPLICATOR "seen_txns" is given up
    And the background state change is still running after "2s"
    When node "{{owner}}" is started
    Then within "120s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator seen_txns
      single unit: applied, examined 1100, changed 1100, rows 1100, in flight 0
      """
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR seen_txns STATE keys FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "keys"
      /rows = 1
      """
    And the last command output contains
      """
      tenant-1
      """

  Scenario Outline: A condition on the first fields of the key examines only the branches it selects across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, user_id I64, txn_id I64, attempt I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA user_key ( tenant STRING, user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, user_id integer, txn_id integer, attempt integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_user SCHEMA user_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_user WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_user;
      CREATE VHOST edge state-seek-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_user SET tenant = message.tenant, user_id = message.user_id
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_user
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are posted to node "node-1" host "state-seek-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","user_id":1,"txn_id":10,"attempt":1}
      {"tenant":"beta","user_id":1,"txn_id":10,"attempt":1}
      {"tenant":"acme","user_id":2,"txn_id":10,"attempt":1}
      {"tenant":"beta","user_id":2,"txn_id":10,"attempt":1}
      {"tenant":"acme","user_id":3,"txn_id":10,"attempt":1}
      {"tenant":"beta","user_id":3,"txn_id":10,"attempt":1}
      {"tenant":"acme","user_id":4,"txn_id":10,"attempt":1}
      {"tenant":"beta","user_id":4,"txn_id":10,"attempt":1}
      {"tenant":"acme","user_id":1,"txn_id":20,"attempt":1}
      {"tenant":"beta","user_id":1,"txn_id":20,"attempt":1}
      {"tenant":"acme","user_id":2,"txn_id":20,"attempt":1}
      {"tenant":"beta","user_id":2,"txn_id":20,"attempt":1}
      {"tenant":"acme","user_id":3,"txn_id":20,"attempt":1}
      {"tenant":"beta","user_id":3,"txn_id":20,"attempt":1}
      {"tenant":"acme","user_id":4,"txn_id":20,"attempt":1}
      {"tenant":"beta","user_id":4,"txn_id":20,"attempt":1}
      """
    Given client "operator" is connected to node "node-1"
    And client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "seen_txns" hold 16 rows
    And within "30s" a client of every node sees relay "incoming" hold 8 materialized rows
    # Leading key field plus range on the second key field.
    When client "operator" executes these Plexus commands
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE branch.tenant = 'acme' AND branch.user_id > 2 AND state.txn_id = 10;
      """
    Then the last command output contains
      """
      deleted 2 rows of table 'keys' of deduplicator 'seen_txns' in 2 of 2 examined branches
      """
    # Leading key field alone.
    When client "operator" executes these Plexus commands
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE branch.tenant = 'acme' AND state.txn_id = 20;
      """
    Then the last command output contains
      """
      deleted 4 rows of table 'keys' of deduplicator 'seen_txns' in 4 of 4 examined branches
      """
    # Condition naming no leading key field still examines every branch and deletes only matching rows.
    When client "operator" executes these Plexus commands
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE branch.user_id = 1 AND state.txn_id = 10;
      """
    Then the last command output contains
      """
      deleted 2 rows of table 'keys' of deduplicator 'seen_txns' in 2 of 8 examined branches
      """
    Then within "30s" client "reader" sees deduplicator "seen_txns" hold 8 rows
    # UPDATE shares the same seek and examines only the matching range.
    When client "operator" executes these Plexus commands
      """
      UPDATE RELAY incoming MATERIALIZED STATE record SET attempt = 99 WHERE branch.tenant = 'acme' AND branch.user_id >= 2 AND branch.user_id < 4;
      """
    Then the last command output contains
      """
      updated 2 rows of table 'record' of relay 'incoming' in 2 of 2 examined branches
      """
    # Seek during a partition count change deletes and reports each matching row once.
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_user SET PARTITIONS 4;
      """
    And client "operator" executes these Plexus commands
      """
      DELETE RELAY incoming MATERIALIZED STATE record WHERE branch.tenant = 'acme' AND branch.user_id >= 2 AND branch.user_id <= 3;
      """
    Then the last command output contains
      """
      deleted 2 rows of table 'record' of relay 'incoming' in 2 of 2 examined branches
      """
    Then within "30s" a client of every node sees relay "incoming" hold 6 materialized rows
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY incoming MATERIALIZED STATE record WHERE state.attempt = 99 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "record"
      /rows = 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # node-3 keeps the records and node-1 the list of branches, which stays where the relay began. The two
  # lose each other, and node-1 hears of no node by gossip any more, while node-2 still reaches both. So
  # node-1 begins the branch of "beta" without telling node-3, and node-2 brings node-3 its first record.
  # A statement that went by the list node-3 has would pass over that record and report that it is done.
  Scenario: A statement waits for the list that names a branch its server has not heard of, and records go on
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT first_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
      CREATE SCHEMA payment ( tenant STRING, amount I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, amount integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE PLACEMENT records_node FOR payments REQUIRE NODES WHERE node.name = 'node-3';
      CREATE SUBSCRIPTION payments_seen TO payments;
      START;
      """
    And http payload is posted to node "node-2" with host "state-changes-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","amount":1}
      """
    Then within "60s" node "node-2" eventually reports materialized state for relay "payments" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","amount":1}}
      """
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-1" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-3" omits node "node-1" from its live interconnect targets
    And node "node-2" lists node "node-3" among its live interconnect targets
    When http payload is posted to node "node-2" with host "state-changes-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","amount":2}
      """
    Then within "60s" node "node-2" eventually reports describe relay as "rows: 2"
      """
      DESCRIBE RELAY payments;
      """
    # The limit of the statement ends the wait, and nothing is changed by then.
    Given client "operator" is connected to node "node-2" with cluster seeds
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY payments MATERIALIZED STATE record SET amount = 0 CANCEL AFTER 2s;
      """
    Then the typed state change report is
      """
      update record of relay payments
      single unit: cancelled limit_passed, examined 0, changed 0, rows 0, in flight 0
      """
    When client "operator" begins this state change in the background
      """
      UPDATE RELAY payments MATERIALIZED STATE record SET amount = state.amount + 100;
      """
    Then the background state change is still running after "2s"
    # Only the statement waits. The next record of "alpha" passes the relay and becomes its row.
    When http payload is posted to node "node-2" with host "state-changes-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","amount":3}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"alpha"} payload={"amount":1,"tenant":"alpha"}
      key={"tenant":"beta"} payload={"amount":2,"tenant":"beta"}
      key={"tenant":"alpha"} payload={"amount":3,"tenant":"alpha"}
      """
    And the background state change is still running after "1s"
    When gossip exchanges involving node "node-1" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "60s" the background state change ends
    And the typed state change report is
      """
      update record of relay payments
      single unit: applied, examined 2, changed 2, rows 2, in flight 0
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY payments MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output is a state table with exactly these rows in this order
      | partition | branch.tenant | state.amount |
      | 0         | alpha         | 103          |
      | 0         | beta          | 102          |
    When client "operator" executes these Plexus commands
      """
      DELETE RELAY payments MATERIALIZED STATE record;
      """
    Then the typed state change report is
      """
      delete record of relay payments
      single unit: applied, examined 2, changed 2, rows 2, in flight 0
      """
    And within "30s" a client of every node sees relay "payments" hold 0 materialized rows

  # Under eight partitions xi and beta move from partitions 0 and 1 into 4 and 5, and zeta is new in 5.
  # node-3 keeps the records, node-2 the lists of the partitions the keys leave, and node-1 those of the
  # added ones. A new list goes to the node with most relays of its partition, so node-1 has two that
  # nothing uses. node-1 and node-3 have lost each other when the keys move, so node-3 hears of it from
  # node-2 alone.
  Scenario: A delete reaches the records of keys that moved to partitions whose lists its server cannot hear of
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, tier I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier integer );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY first_spare SCHEMA profile PARAMETRIZED BY by_tenant;
      CREATE RELAY second_spare SCHEMA profile PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-changes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR profiles_in FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      RELOCATE RELAY profiles ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE RELAY first_spare, RELAY second_spare ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE PLACEMENT records_node FOR profiles REQUIRE NODES WHERE node.name = 'node-3';
      CREATE PLACEMENT spares_node FOR first_spare, second_spare REQUIRE NODES WHERE node.name = 'node-1';
      """
    And these events are posted to node "node-2" host "state-changes-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"xi","tier":1}
      {"tenant":"beta","tier":2}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    Given the takeovers of moved keys by parametrizer "by_tenant" are held back
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And these events are posted to node "node-2" host "state-changes-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"zeta","tier":3}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 3 materialized rows
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      previous partitions: 4
      parametrizer by_tenant partition 0: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 4: owner=node-1 held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 5: owner=node-1 held=0 claiming=0 waiting=0 claimed=0
      """
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-1" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-3" omits node "node-1" from its live interconnect targets
    When the takeovers of moved keys by parametrizer "by_tenant" go on
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 4: owner=node-1 held=0 claiming=0 waiting=0 claimed=1
      parametrizer by_tenant partition 5: owner=node-1 held=0 claiming=0 waiting=0 claimed=1
      """
    Given client "operator" is connected to node "node-2" with cluster seeds
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output is a state table with exactly these rows in this order
      | branch.tenant | state.tier |
      | xi            | 1          |
      | beta          | 2          |
      | zeta          | 3          |
    # node-1 has not answered yet, so the statement cannot know that it has every branch.
    When client "operator" begins this state change in the background
      """
      DELETE RELAY profiles MATERIALIZED STATE record;
      """
    Then the background state change is still running after "2s"
    When gossip exchanges involving node "node-1" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "60s" the background state change ends
    And the last command output contains
      """
      deleted 3 rows of table 'record' of relay 'profiles'
      """
    And within "30s" a client of every node sees relay "profiles" hold 0 materialized rows
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" reports no partition transition

  # The producer decides where a key lies when a parametrizer inherits its partitions from Kafka. node-3
  # keeps the records, node-2 the lists of the partitions the topic starts with, and node-1, which has
  # most relays of it, the list of partition 2, which the growth adds. The state replica of that list is
  # on node-3. Once node-1 and node-3 have lost each other, "beta" moves from partition 1 to partition 2
  # with a new record, which node-2 brings to node-3. It lies in partition 2, and the list of partition 2
  # that node-3 has does not name "beta". A statement that went by that list alone would pass over the
  # record and report that it is done. The list of partition 1 still says that "beta" left, as long as
  # the replica on node-3 does not know where it went.
  Scenario: A delete reaches the record of a key that moved with its Kafka partition while its server was cut off
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "missed_moves_{{test_id}}" exists with 2 partitions
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, tier I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier integer );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY first_spare SCHEMA profile PARAMETRIZED BY by_tenant;
      CREATE RELAY second_spare SCHEMA profile PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'missed_moves_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'readers_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE PLACEMENT intake_node FOR reader REQUIRE NODES WHERE node.name = 'node-2';
      START;
      """
    Then within "60s" node "node-2" eventually reports status containing "kind=relay name=profiles unit=partition:1 owner=node-2"
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      RELOCATE RELAY profiles ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE RELAY first_spare, RELAY second_spare ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE PLACEMENT records_node FOR profiles REQUIRE NODES WHERE node.name = 'node-3';
      CREATE PLACEMENT spares_node FOR first_spare, second_spare REQUIRE NODES WHERE node.name = 'node-1';
      """
    Then within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "missed_moves_{{test_id}}" partition 0
      """
      {"tenant":"acme","tier":1}
      """
    And Kafka message is published to topic "missed_moves_{{test_id}}" partition 1
      """
      {"tenant":"beta","tier":2}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    When Kafka topic "missed_moves_{{test_id}}" partition count is changed to 3
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      partitions: 3
      external partitions: 3
      previous partitions: 2
      parametrizer by_tenant partition 0: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=0
      """
    And within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "missed_moves_{{test_id}}" partition 2
      """
      {"tenant":"acme","tier":10}
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 0: owner=node-2 held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=1
      relay profiles partition 0: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=1
      """
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-1" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-3" omits node "node-1" from its live interconnect targets
    When Kafka message is published to topic "missed_moves_{{test_id}}" partition 2
      """
      {"tenant":"beta","tier":20}
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=2
      relay profiles partition 1: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=2
      """
    Given client "operator" is connected to node "node-2" with cluster seeds
    When client "operator" begins this state change in the background
      """
      DELETE RELAY profiles MATERIALIZED STATE record;
      """
    Then the background state change is still running after "2s"
    When gossip exchanges involving node "node-1" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "60s" the background state change ends
    And the last command output contains
      """
      deleted 2 rows of table 'record' of relay 'profiles'
      """
    And within "30s" a client of every node sees relay "profiles" hold 0 materialized rows
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" reports no partition transition

  # The nodes and the lists are those of the scenario above, without a state replica. Here "beta" moves
  # with a note, which passes the records by, so its record stays where it is. node-2 tells node-3 that
  # "beta" left partition 1, and then forgets it. No list on node-3 names "beta" any more.
  Scenario: A read shows the record of a key whose server heard only that it left
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "missed_moves_{{test_id}}" exists with 2 partitions
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, kind STRING, tier I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, kind string, tier integer );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY notes SCHEMA profile PARAMETRIZED BY by_tenant;
      CREATE RELAY spare SCHEMA profile PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'missed_moves_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'readers_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING profile_codec
        TO profiles INHERIT ALL WHERE message.kind = 'profile'
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE
        TO notes INHERIT ALL WHERE message.kind = 'note'
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE PLACEMENT intake_node FOR reader REQUIRE NODES WHERE node.name = 'node-2';
      START;
      """
    Then within "60s" node "node-2" eventually reports status containing "kind=relay name=profiles unit=partition:1 owner=node-2"
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      RELOCATE RELAY profiles ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE RELAY notes, RELAY spare ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE PLACEMENT records_node FOR profiles REQUIRE NODES WHERE node.name = 'node-3';
      CREATE PLACEMENT notes_node FOR notes, spare REQUIRE NODES WHERE node.name = 'node-1';
      """
    Then within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "missed_moves_{{test_id}}" partition 0
      """
      {"tenant":"acme","kind":"profile","tier":1}
      """
    And Kafka message is published to topic "missed_moves_{{test_id}}" partition 1
      """
      {"tenant":"beta","kind":"profile","tier":2}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    When Kafka topic "missed_moves_{{test_id}}" partition count is changed to 3
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      partitions: 3
      external partitions: 3
      previous partitions: 2
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=0
      """
    And within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-1" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-3" omits node "node-1" from its live interconnect targets
    When Kafka message is published to topic "missed_moves_{{test_id}}" partition 2
      """
      {"tenant":"beta","kind":"note","tier":0}
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 0: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-2 held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=1
      relay profiles partition 1: owner=node-3 held=1 claiming=0 waiting=0 claimed=0
      """
    Given client "operator" is connected to node "node-2" with cluster seeds
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output is a state table with exactly these rows in this order
      | branch.tenant | state.tier |
      | acme          | 1          |
      | beta          | 2          |
    When gossip exchanges involving node "node-1" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    And client "operator" executes these Plexus commands
      """
      DELETE RELAY profiles MATERIALIZED STATE record;
      """
    Then the last command output contains
      """
      deleted 2 rows of table 'record' of relay 'profiles'
      """
    And within "30s" a client of every node sees relay "profiles" hold 0 materialized rows

  # node-3 keeps the records and the state replica of partition 2's branch list; node-2 owns the
  # lists of partitions 0 and 1; node-1 owns partition 2's list. Once node-1 and node-3 are cut off,
  # "beta" moves from partition 1 to partition 2, so node-3's replica has only "acme". node-1 is
  # then stopped for good while the snapshot and expiry scan intervals are ten minutes away, so
  # node-3 takes partition 2 over without "beta", while partition 1 on node-2 still remembers giving
  # "beta" away. A DELETE running before node-3's next maintenance tick must still reach "beta" and
  # leave no row behind.
  Scenario: A delete reaches the record of a branch whose new partition lost the server with its list
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "20s"
    And branch expiration scan interval is configured as "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "lost_list_delete_{{test_id}}" exists with 2 partitions
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, tier I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier integer );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'lost_list_delete_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'readers_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE PLACEMENT intake_node FOR reader REQUIRE NODES WHERE node.name = 'node-2';
      START;
      """
    Then within "60s" node "node-2" eventually reports status containing "kind=relay name=profiles unit=partition:1 owner=node-2"
    And within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "lost_list_delete_{{test_id}}" partition 0
      """
      {"tenant":"acme","tier":1}
      """
    And Kafka message is published to topic "lost_list_delete_{{test_id}}" partition 1
      """
      {"tenant":"beta","tier":2}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-2;
      UNCORDON NODE node-1;
      """
    And Kafka topic "lost_list_delete_{{test_id}}" partition count is changed to 3
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      partitions: 3
      external partitions: 3
      previous partitions: 2
      parametrizer by_tenant partition 0: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=0
      """
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      UNCORDON NODE node-2;
      RELOCATE RELAY profiles ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE PLACEMENT records_node FOR profiles REQUIRE NODES WHERE node.name = 'node-3';
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 0: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 0: owner=node-3 held=1 claiming=0 waiting=0 claimed=0
      relay profiles partition 1: owner=node-3 held=1 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      """
    And within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "lost_list_delete_{{test_id}}" partition 2
      """
      {"tenant":"acme","tier":10}
      """
    Then within "40s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 0: owner=node-2 held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=1
      relay profiles partition 0: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 1: owner=node-3 held=1 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=1
      """
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-1" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-3" omits node "node-1" from its live interconnect targets
    When Kafka message is published to topic "lost_list_delete_{{test_id}}" partition 2
      """
      {"tenant":"beta","tier":20}
      """
    Then within "40s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=2
      relay profiles partition 0: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 1: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=2
      """
    When node "node-1" is stopped
    And gossip exchanges involving node "node-1" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 0: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 1: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=2
      """
    Given client "operator" is connected to node "node-2"
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output is a state table with exactly these rows in this order
      | branch.tenant | state.tier |
      | acme          | 10         |
      | beta          | 20         |
    When client "operator" executes these Plexus commands
      """
      DELETE RELAY profiles MATERIALIZED STATE record;
      """
    Then the last command output contains
      """
      deleted 2 rows of table 'record' of relay 'profiles'
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /table = "record"
      /rows = 0
      """

  # Same lost-owner window as above, verified for UPDATE ... STATE.
  Scenario: An update reaches the record of a branch whose new partition lost the server with its list
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "20s"
    And branch expiration scan interval is configured as "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "lost_list_update_{{test_id}}" exists with 2 partitions
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, tier I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier integer );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'lost_list_update_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'readers_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE PLACEMENT intake_node FOR reader REQUIRE NODES WHERE node.name = 'node-2';
      START;
      """
    Then within "60s" node "node-2" eventually reports status containing "kind=relay name=profiles unit=partition:1 owner=node-2"
    And within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "lost_list_update_{{test_id}}" partition 0
      """
      {"tenant":"acme","tier":1}
      """
    And Kafka message is published to topic "lost_list_update_{{test_id}}" partition 1
      """
      {"tenant":"beta","tier":2}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-2;
      UNCORDON NODE node-1;
      """
    And Kafka topic "lost_list_update_{{test_id}}" partition count is changed to 3
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      partitions: 3
      external partitions: 3
      previous partitions: 2
      parametrizer by_tenant partition 0: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=0
      """
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      UNCORDON NODE node-2;
      RELOCATE RELAY profiles ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE PLACEMENT records_node FOR profiles REQUIRE NODES WHERE node.name = 'node-3';
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 0: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 0: owner=node-3 held=1 claiming=0 waiting=0 claimed=0
      relay profiles partition 1: owner=node-3 held=1 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      """
    And within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "lost_list_update_{{test_id}}" partition 2
      """
      {"tenant":"acme","tier":10}
      """
    Then within "40s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 0: owner=node-2 held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=1
      relay profiles partition 0: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 1: owner=node-3 held=1 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=1
      """
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-1" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-3" omits node "node-1" from its live interconnect targets
    When Kafka message is published to topic "lost_list_update_{{test_id}}" partition 2
      """
      {"tenant":"beta","tier":20}
      """
    Then within "40s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=2
      relay profiles partition 0: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 1: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=2
      """
    When node "node-1" is stopped
    And gossip exchanges involving node "node-1" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      parametrizer by_tenant partition 1: owner=node-2 held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 0: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 1: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      relay profiles partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=2
      """
    Given client "operator" is connected to node "node-2"
    When client "operator" executes these Plexus commands
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET tier = state.tier + 100;
      """
    Then the last command output contains
      """
      updated 2 rows of table 'record' of relay 'profiles'
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output is a state table with exactly these rows in this order
      | branch.tenant | state.tier |
      | acme          | 110        |
      | beta          | 120        |
