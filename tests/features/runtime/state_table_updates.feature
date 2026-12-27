@state_table_updates
Feature: Correcting a relay's materialized record while the graph keeps running
  An operator corrects the record a relay keeps for a branch, and nothing else: every reader takes
  the corrected record from its next batch on, and the source stays the authority, because the next
  newer record it sends replaces the correction. The statement checks the whole SET list before it
  changes anything, and the reply says for every partition how many records it changed.

  # Eta lies in partition 0 and gamma in partition 1. The source names the time of every record, so a
  # record it sends later can be the older one.
  Scenario Outline: Every reader takes the corrected record from its next batch on until the source sends a newer one, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA sent_profile ( tenant STRING, enabled BOOL, quota I64, label STRING, tier STRING, sent_at DATETIME );
      CREATE SCHEMA profile ( tenant STRING, enabled BOOL, quota I64, label STRING, tier STRING );
      CREATE SCHEMA event ( tenant STRING, txn_id I64 );
      CREATE SCHEMA priced ( tenant STRING, txn_id I64, enabled BOOL, quota I64, tier STRING, reader STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, enabled boolean, quota integer, label string, tier string, sent_at string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA sent_profile ENCODE sent_at AS RFC3339;
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY sampled_profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY priced_events SCHEMA priced PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-updates-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE ACK MAX 64 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING profile_codec TIMESTAMP AT sent_at
        TO profiles INHERIT ALL EXCEPT sent_at PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION waits_for_profile FROM incoming PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED WAIT
        TO priced_events INHERIT ALL SET enabled = relay_state.profiles.enabled,
          quota = relay_state.profiles.quota, tier = relay_state.profiles.tier, reader = 'waits'
        FLUSH IMMEDIATE;
      CREATE JUNCTION skips_without_profile FROM incoming PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED SKIP
        TO priced_events INHERIT ALL SET enabled = relay_state.profiles.enabled,
          quota = relay_state.profiles.quota, tier = relay_state.profiles.tier, reader = 'skips'
        FLUSH IMMEDIATE;
      CREATE GENERATOR samples_profiles USING MATERIALIZED STATE profiles EACH 100ms
        PARAMETRIZED BY by_tenant TO sampled_profiles
          SET tenant = branch.tenant, enabled = relay_state.profiles.enabled,
            quota = relay_state.profiles.quota, label = relay_state.profiles.label,
            tier = relay_state.profiles.tier
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION priced_sub TO priced_events;
      START;
      """
    And these events are acknowledged within "60s" by node "node-1" host "state-updates-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","enabled":true,"quota":10,"label":"10","tier":"gold","sent_at":"2026-01-01T00:00:10Z"}
      {"tenant":"gamma","enabled":true,"quota":30,"label":"30","tier":"gold","sent_at":"2026-01-01T00:00:10Z"}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    And within "30s" node "node-1" eventually reports materialized state for relay "sampled_profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","enabled":true,"quota":10,"label":"10","tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","enabled":true,"quota":30,"label":"30","tier":"gold"}}
      """
    # Eta's record is wrong, and gamma's is not.
    Given client "operator" is connected to node "node-1"
    When client "operator" executes these Plexus commands
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET enabled = false WHERE branch.tenant = 'eta';
      """
    Then the typed state change report is
      """
      update record of relay profiles
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 0, changed 0, rows 0, in flight 0
      """
    And the last command output contains
      """
      updated 1 row of table 'record' of relay 'profiles' in 1 of 1 examined branch
      """
    When these events are posted to node "node-1" host "state-updates-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1}
      {"tenant":"gamma","txn_id":2}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"eta"} payload={"enabled":false,"quota":10,"reader":"skips","tenant":"eta","tier":"gold","txn_id":1}
      key={"tenant":"eta"} payload={"enabled":false,"quota":10,"reader":"waits","tenant":"eta","tier":"gold","txn_id":1}
      key={"tenant":"gamma"} payload={"enabled":true,"quota":30,"reader":"skips","tenant":"gamma","tier":"gold","txn_id":2}
      key={"tenant":"gamma"} payload={"enabled":true,"quota":30,"reader":"waits","tenant":"gamma","tier":"gold","txn_id":2}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "sampled_profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","enabled":false,"quota":10,"label":"10","tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","enabled":true,"quota":30,"label":"30","tier":"gold"}}
      """
    # Each assignment reads what the ones before it wrote, and a read with the same condition agrees.
    When client "operator" executes these Plexus commands
      """
      UPDATE RELAY profiles MATERIALIZED STATE record
        SET quota = state.quota * 2, label = CAST(state.quota), tier = concat(branch.tenant, '-', state.label)
        WHERE state.enabled OR branch.tenant = 'eta';
      """
    Then the typed state change report is
      """
      update record of relay profiles
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    And the last command output contains
      """
      updated 2 rows of table 'record' of relay 'profiles' in 2 of 2 examined branches
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record WHERE state.enabled OR branch.tenant = 'eta' FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","enabled":false,"quota":20,"label":"20","tier":"eta-20"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","enabled":true,"quota":60,"label":"60","tier":"gamma-60"}}
      """
    # The record keeps the time its source gave it: a record sent before that time is the older one.
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record WHERE branch.tenant = 'eta' FORMAT TEXT;
      """
    Then the last command output contains
      """
      "state.ingested_at_low_watermark":"2026-01-01T00:00:10+00:00","state.ingested_at_high_watermark":"2026-01-01T00:00:10+00:00"
      """
    When these events are acknowledged within "60s" by node "node-1" host "state-updates-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","enabled":true,"quota":1,"label":"1","tier":"older","sent_at":"2026-01-01T00:00:09Z"}
      {"tenant":"gamma","enabled":true,"quota":3,"label":"3","tier":"older","sent_at":"2026-01-01T00:00:09Z"}
      """
    And these events are posted to node "node-1" host "state-updates-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":3}
      {"tenant":"gamma","txn_id":4}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"eta"} payload={"enabled":false,"quota":20,"reader":"skips","tenant":"eta","tier":"eta-20","txn_id":3}
      key={"tenant":"eta"} payload={"enabled":false,"quota":20,"reader":"waits","tenant":"eta","tier":"eta-20","txn_id":3}
      key={"tenant":"gamma"} payload={"enabled":true,"quota":60,"reader":"skips","tenant":"gamma","tier":"gamma-60","txn_id":4}
      key={"tenant":"gamma"} payload={"enabled":true,"quota":60,"reader":"waits","tenant":"gamma","tier":"gamma-60","txn_id":4}
      """
    # A record sent after that time is the newer one, and replaces the correction of its branch alone.
    When these events are acknowledged within "60s" by node "node-1" host "state-updates-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","enabled":true,"quota":11,"label":"11","tier":"newer","sent_at":"2026-01-01T00:00:11Z"}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","enabled":true,"quota":11,"label":"11","tier":"newer"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","enabled":true,"quota":60,"label":"60","tier":"gamma-60"}}
      """
    When these events are posted to node "node-1" host "state-updates-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":5}
      {"tenant":"gamma","txn_id":6}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"eta"} payload={"enabled":true,"quota":11,"reader":"skips","tenant":"eta","tier":"newer","txn_id":5}
      key={"tenant":"eta"} payload={"enabled":true,"quota":11,"reader":"waits","tenant":"eta","tier":"newer","txn_id":5}
      key={"tenant":"gamma"} payload={"enabled":true,"quota":60,"reader":"skips","tenant":"gamma","tier":"gamma-60","txn_id":6}
      key={"tenant":"gamma"} payload={"enabled":true,"quota":60,"reader":"waits","tenant":"gamma","tier":"gamma-60","txn_id":6}
      """
    And cluster observability metric "nervix_state_rows_changed_total" with labels eventually totals 3
      """
      domain="{{domain}}"
      table="record"
      operation="update"
      outcome="applied"
      """
    When client "operator" executes these Plexus commands
      """
      DESCRIBE RELAY profiles;
      """
    Then the last command output contains
      """
      state_rows_changed_total table=record operation=update outcome=applied
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A SET list the record cannot take is refused before any record changes, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( quota I64, note STRING, nickname STRING OPTIONAL, token STRING SENSITIVE );
      CREATE SCHEMA sent_profile ( tenant STRING, quota I64, note STRING, nickname STRING OPTIONAL, token STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA quota_key ( quota I64 );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, quota integer, note string, nickname string OPTIONAL, token string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA sent_profile;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_profiles SCHEMA profile PARAMETRIZED BY by_tenant;
      CREATE VHOST edge state-updates-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec
        TO profiles INHERIT ALL EXCEPT tenant PARAMETRIZED BY by_tenant SET tenant = input.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_quotas FROM profiles
        DEDUPLICATE ON SCHEMA quota_key INHERIT quota
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_profiles INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are posted to node "node-1" host "state-updates-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","quota":10,"note":"first","token":"eta-token"}
      {"tenant":"gamma","quota":30,"note":"second","token":"gamma-token"}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    Given client "operator" is connected to node "node-1"
    Then within "30s" client "operator" sees deduplicator "seen_quotas" hold 2 rows
    # The key of a branch says which branch it is, so no statement changes it.
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET branch.tenant = 'zeta';
      """
    Then the last command error contains
      """
      the SET list of the statement is not valid
      """
    And the last command error contains
      """
      'branch.tenant' is a branch key field, which cannot be set
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1, tenant = 'zeta';
      """
    Then the last command error contains
      """
      'tenant' is a branch key field
      """
    And the last command carries no state change report
    # Neither does one change what the relay notes about the record, nor a field the record lacks.
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET ingested_at_high_watermark = state.ingested_at_low_watermark;
      """
    Then the last command error contains
      """
      'ingested_at_high_watermark' is read-only
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET missing = 1;
      """
    Then the last command error contains
      """
      'missing' is not a field of the table; SET changes: quota, note, nickname, token
      """
    And the last command carries no state change report
    # A value has exactly the type of its field, and a field that is not OPTIONAL always has one.
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 'ten';
      """
    Then the last command error contains
      """
      the SET list of the statement is not valid
      """
    And the last command error contains
      """
      'quota'
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET note = state.nickname;
      """
    Then the last command error contains
      """
      'note'
      """
    And the last command error contains
      """
      null
      """
    And the last command carries no state change report
    # A sensitive value reaches a field that is not SENSITIVE only by an explicit leak.
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET note = state.token;
      """
    Then the last command error contains
      """
      leak_sensitive
      """
    And the last command carries no state change report
    # An assignment reads the record, its branch and constants, and computes the same value each time.
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET note = message.note;
      """
    Then the last command error contains
      """
      is unavailable in SET of a state row. SET reads state.
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET note = state.missing;
      """
    Then the last command error contains
      """
      unknown column 'state.missing'; SET reads: branch.tenant, state.quota, state.note, state.nickname, state.token
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET note = uuid_v4();
      """
    Then the last command error contains
      """
      'uuid_v4' is not deterministic
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1 WHERE state.quota = 'ten';
      """
    Then the last command error contains
      """
      the condition of the statement is not valid
      """
    And the last command carries no state change report
    # Only a materialized record can be corrected in place.
    When client "operator" submits this Plexus command request
      """
      UPDATE DEDUPLICATOR seen_quotas STATE keys SET quota = 1;
      """
    Then the last command error contains
      """
      table 'keys' of deduplicator 'seen_quotas' does not accept UPDATE
      """
    And the last command error contains
      """
      tables that accept UPDATE: inferencer state, relay record
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY unique_profiles MATERIALIZED STATE record SET quota = 1;
      """
    Then the last command error contains
      """
      relay 'unique_profiles' keeps no materialized state
      """
    And the last command carries no state change report
    # No transaction takes the statement as a step.
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      """
    And client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1;
      """
    Then the last command error contains
      """
      UPDATE STATE cannot be queued in a transaction
      """
    And the last command carries no state change report
    When client "operator" executes these Plexus commands
      """
      REVERT;
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record WHERE state.token = concat(branch.tenant, '-token') FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"eta"},"fields":{"quota":10,"note":"first","token":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"gamma"},"fields":{"quota":30,"note":"second","token":"\u003cmasked\u003e"}}
      """
    # What a statement leaks on purpose is written, and a sensitive field stays masked.
    When client "operator" executes these Plexus commands
      """
      UPDATE RELAY profiles MATERIALIZED STATE record
        SET note = leak_sensitive(state.token), token = 'rotated', nickname = branch.tenant
        WHERE branch.tenant = 'gamma';
      """
    Then the typed state change report is
      """
      update record of relay profiles
      partition 0: applied, examined 0, changed 0, rows 0, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record WHERE state.token = 'rotated' OR branch.tenant = 'eta' FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"eta"},"fields":{"quota":10,"note":"first","token":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"gamma"},"fields":{"quota":30,"note":"gamma-token","nickname":"gamma","token":"\u003cmasked\u003e"}}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Eta has seen no visit yet, so the quota for each visit cannot be computed for it.
  Scenario Outline: A record its SET list fails on stays as it is and is reported while the others change, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, visits I64, quota I64, tier STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, visits integer, quota integer, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY settings SCHEMA profile UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge state-updates-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR settings_ingestor FROM settings_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec
        TO settings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are posted to node "node-1" host "state-updates-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","visits":0,"quota":100,"tier":"gold"}
      {"tenant":"gamma","visits":4,"quota":100,"tier":"gold"}
      """
    And these events are posted to node "node-1" host "state-updates-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"everyone","visits":0,"quota":100,"tier":"gold"}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    And within "30s" a client of every node sees relay "settings" hold 1 materialized rows
    Given client "operator" is connected to node "node-1"
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET tier = 'silver', quota = 100 / state.visits;
      """
    Then the typed state change report is
      """
      update record of relay profiles
      partition 0: failed assignment_failed, examined 1, changed 0, rows 0, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      failed branch of partition 0: assignment_failed
      """
    And the last command error contains
      """
      failed in 1 of 2 partitions: a value of the SET list could not be computed
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","visits":0,"quota":100,"tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","visits":4,"quota":25,"tier":"silver"}}
      """
    # A relay without a parametrizer keeps one record, which has no branch to read.
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY settings MATERIALIZED STATE record SET tier = branch.tenant;
      """
    Then the last command error contains
      """
      the SET list of the statement is not valid
      """
    And the last command carries no state change report
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY settings MATERIALIZED STATE record SET quota = 100 / state.visits;
      """
    Then the typed state change report is
      """
      update record of relay settings
      single unit: failed assignment_failed, examined 1, changed 0, rows 0, in flight 0
      failed branch of single unit: assignment_failed
      """
    When client "operator" executes these Plexus commands
      """
      UPDATE RELAY settings MATERIALIZED STATE record SET tenant = 'nobody', quota = state.visits WHERE state.visits = 0;
      """
    Then the typed state change report is
      """
      update record of relay settings
      single unit: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY settings MATERIALIZED STATE record WHERE state.visits = 0 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 1 complete rows
    And the last typed inspection rows match
      """
      {"branch":null,"fields":{"tenant":"nobody","visits":0,"quota":0,"tier":"gold"}}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The update finishes partition 0, where eta lies, while partition 1, where gamma lies, is held
  # before its owner begins.
  Scenario Outline: An update ended early leaves the records it did not reach, and a newer record that arrives while one waits is the one it corrects, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, quota I64, tier STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, quota integer, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge state-updates-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these events are posted to node "node-1" host "state-updates-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","quota":10,"tier":"gold"}
      {"tenant":"gamma","quota":30,"tier":"gold"}
      """
    Then within "30s" a client of every node sees relay "profiles" hold 2 materialized rows
    Given client "operator" is connected to node "node-1"
    And the state change of partition 1 of RELAY "profiles" is held
    When client "operator" submits this Plexus command request
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET quota = state.quota + 1 CANCEL AFTER 3s;
      """
    Then the typed state change report is
      """
      update record of relay profiles
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: cancelled limit_passed, examined 0, changed 0, rows 0, in flight 0
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","quota":11,"tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","quota":30,"tier":"gold"}}
      """
    Given the state change of partition 1 of RELAY "profiles" is held
    When client "operator" begins this state change in the background
      """
      UPDATE RELAY profiles MATERIALIZED STATE record SET quota = state.quota + 1;
      """
    Then the state change of partition 1 of RELAY "profiles" reaches its hold
    When these events are posted to node "node-1" host "state-updates-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"gamma","quota":70,"tier":"newer"}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","quota":12,"tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","quota":70,"tier":"newer"}}
      """
    When the held state change of partition 1 of RELAY "profiles" is released
    Then within "30s" the background state change ends
    And the typed state change report is
      """
      update record of relay profiles
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When client "operator" executes these Plexus commands
      """
      SHOW RELAY profiles MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last typed inspection has 2 returned rows and 2 complete rows
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","quota":12,"tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","quota":71,"tier":"newer"}}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
