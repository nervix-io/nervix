Feature: Named deduplicator keys

  Scenario Outline: Named keys keep their values and first-seen times through restart and restore
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (tenant STRING, code I64, trail <trail_type> OPTIONAL, attempt STRING);
      CREATE SCHEMA event_key (seen_at I16, trail <trail_type> OPTIONAL);
      CREATE WIRE JSON SCHEMA wire_event MODE STRICT (
        tenant string, code integer, trail array OPTIONAL, attempt string
      );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA wire_event TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY first_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge named-key-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR remembered FROM incoming
        DEDUPLICATE ON SCHEMA event_key INHERIT trail
          SET seen_at = <key_code>, seen_at = output.seen_at
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO first_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION first_events_subscription TO first_events;
      START;
      """
    And http payload is posted to node "node-1" with host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":7,"trail":[[1,2],[3]],"attempt":"first"}
      """
    And http payload is posted to node "node-1" with host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"west","code":7,"trail":[[1,2],[3]],"attempt":"first-west"}
      """
    And http payload is posted to node "node-1" with host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":7,"trail":[[1,9],[3]],"attempt":"changed-leaf"}
      """
    And http payload is posted to node "node-1" with host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":7,"trail":[[2,1],[3]],"attempt":"permuted"}
      """
    And http payload is posted to node "node-1" with host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":7,"trail":[[1],[3]],"attempt":"shorter"}
      """
    And http payload is posted to node "node-1" with host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":7,"trail":[],"attempt":"empty"}
      """
    And http payload is posted to node "node-1" with host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":7,"trail":null,"attempt":"null"}
      """
    And http payload is posted to node "node-1" with host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":7,"trail":null,"attempt":"repeat-null"}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"east"} | "attempt":"first"
      key={"tenant":"west"} | "attempt":"first-west"
      key={"tenant":"east"} | "attempt":"changed-leaf"
      key={"tenant":"east"} | "attempt":"permuted"
      key={"tenant":"east"} | "attempt":"shorter"
      key={"tenant":"east"} | "attempt":"empty"
      key={"tenant":"east"} | "attempt":"null"
      """
    And the relay subscription does not receive a payload within "1s"
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "remembered" hold 7 rows
    And the last processor state counts 7 rows in 2 branches
    And the last processor state section "keys" rows match
      """
      {"branch":{"tenant":"east"},"fields":{"seen_at":7,"trail":[[1,2],[3]]}}
      {"branch":{"tenant":"east"},"fields":{"seen_at":7,"trail":[[1,9],[3]]}}
      {"branch":{"tenant":"east"},"fields":{"seen_at":7,"trail":[[2,1],[3]]}}
      {"branch":{"tenant":"east"},"fields":{"seen_at":7,"trail":[[1],[3]]}}
      {"branch":{"tenant":"east"},"fields":{"seen_at":7,"trail":[]}}
      {"branch":{"tenant":"east"},"fields":{"seen_at":7}}
      {"branch":{"tenant":"west"},"fields":{"seen_at":7,"trail":[[1,2],[3]]}}
      """
    And the last deduplicator state has 1 null cells in column "trail"
    And the last deduplicator state dates every visible key in column "seen_at_1"
    And the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "before-restart.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    Given client "after_restart" is connected to node "node-1"
    Then within "30s" client "after_restart" sees deduplicator "remembered" hold 7 rows
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "after-restart.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archives "before-restart.nvxb" and "after-restart.nvxb" have identical deduplicator state
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    When the CLI restores "domain {{domain}} --resume" from "before-restart.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore reports domain "{{domain}}" as "RUNNING" at start version 1
    And the CLI restore reports no warnings
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "after-restore.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archives "before-restart.nvxb" and "after-restore.nvxb" have identical deduplicator state
    When these Plexus commands are executed on the leader node
      """
      SET LABELS ON SCHEMA event_key { 'owner' = 'Operations' };
      ALTER DEDUPLICATOR remembered SET MAX TIME 50m;
      """
    When these Plexus commands fail with "DEDUPLICATE ON compile failed"
      """
      ALTER SCHEMA event_key ALTER FIELD seen_at SET TYPE STRING;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_events TO first_events;
      """
    Then within "60s" node "restored-1" accepts http payload for host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":7,"trail":[[1,2],[3]],"attempt":"replay-after-restore"}
      """
    When http payload is posted to node "restored-1" with host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":8,"trail":[[1,2],[3]],"attempt":"unseen-after-restore"}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"east"} | "attempt":"unseen-after-restore"
      """
    And the relay subscription does not receive a payload within "1s"
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      ALTER SCHEMA event_key RENAME FIELD seen_at TO event_code;
      ALTER DEDUPLICATOR remembered SET DEDUPLICATE ON SCHEMA event_key INHERIT trail
        SET event_code = <key_code>, event_code = output.event_code;
      COMMIT;
      """
    Then within "60s" node "restored-1" accepts http payload for host "named-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","code":7,"trail":[[1,2],[3]],"attempt":"first-after-rename"}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"east"} | "attempt":"first-after-rename"
      """
    Given client "after_rename" is connected to node "restored-1"
    Then within "30s" client "after_rename" sees deduplicator "remembered" hold 1 rows
    And the last processor state section "keys" rows match
      """
      {"branch":{"tenant":"east"},"fields":{"event_code":7,"trail":[[1,2],[3]]}}
      """
    And the last deduplicator state dates every visible key

    Examples:
      | cluster_size | replica_count | trail_type    | key_code                |
      | 1            | 0             | VEC<VEC<I64>> | CAST::<I16>(input.code) |
      | 3            | 1             | VEC<VEC<I64>> | CAST::<I16>(input.code) |
