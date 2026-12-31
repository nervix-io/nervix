@long_catalog_replica_catch_up
Feature: A new replica copies every branch of a quiet graph node across multiple catalog pages
  A replica of a branch-keyed graph node reads the owner's branch checkpoint catalog one page at a
  time, up to --state-replica-catch-up-pages-per-pass pages in each catch-up round. When a quiet
  graph node has more branches than one round reads, the replica must continue reading the
  remaining catalog pages on its own without waiting for another input or offer from the owner.

  Each branch key is padded to 4 KiB so that one 2 MiB catalog page holds 15 branches and 64
  branches span 5 catalog pages.

  Scenario: A replacement replica copies every branch of a quiet deduplicator at one catalog page per pass
    Given runtime replication is configured with replica count 1 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And node-1 starts with state-replica-catch-up-pages-per-pass = 1
    And node-2 starts with state-replica-catch-up-pages-per-pass = 1
    And node-3 starts with state-replica-catch-up-pages-per-pass = 1
    And node-1 starts with runtime-branch-expiration-scan = 1h
    And node-2 starts with runtime-branch-expiration-scan = 1h
    And node-3 starts with runtime-branch-expiration-scan = 1h
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "replacement"
    And a node other than placeholder "replacement" is saved as placeholder "owner"
    And a node other than placeholders "replacement" and "owner" is saved as placeholder "initial_replica"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE {{replacement}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA accepted_event ( tenant STRING, seq I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA accepted_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge long-catalog-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = rpad(message.tenant, 4096, '.')
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_events_key ( seq I64 );
      CREATE DEDUPLICATOR unique_events FROM events DEDUPLICATE ON SCHEMA unique_events_key INHERIT seq
        MAX TIME 30m PARAMETRIZED BY by_tenant
        TO accepted SET tenant = input.tenant, seq = input.seq
        FLUSH IMMEDIATE;
      START;
      RELOCATE DEDUPLICATOR unique_events ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "60s" node "{{owner}}" eventually reports scheduled "deduplicator" "unique_events" owner equals placeholder "owner"
    And within "60s" node "{{owner}}" eventually reports scheduled "deduplicator" "unique_events" with "replicas={{initial_replica}}"
    When 64 http payloads with distinct tenants and sequence 1 are acknowledged by node "{{owner}}" with host "long-catalog-{{test_id}}.example.com" path "/events"
    # Save the owner's branch catalog before the graph goes quiet. The replacement replica
    # must still catch up on its own after the initial replica is lost.
    When these Plexus commands are executed on the leader node
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And these Plexus commands are executed on the leader node
      """
      UNCORDON NODE {{replacement}};
      """
    And node "{{initial_replica}}" is stopped
    Then node "{{owner}}" eventually observes a stable leader
    And within "60s" node "{{owner}}" eventually reports scheduled "deduplicator" "unique_events" with "replicas={{replacement}}"
    # No input arrives while the replacement catches up across all 5 catalog pages.
    When physical time passes for "5s"
    And these Plexus commands are executed on node "{{owner}}"
      """
      CORDON NODE {{initial_replica}};
      """
    And node "{{initial_replica}}" is started
    Then node "{{replacement}}" eventually observes a stable leader
    And within "60s" node "{{replacement}}" eventually reports scheduled "deduplicator" "unique_events" with "replicas={{replacement}}"
    When node "{{owner}}" is stopped
    Then node "{{replacement}}" eventually observes a stable leader
    And within "90s" node "{{replacement}}" eventually reports scheduled "deduplicator" "unique_events" owner equals placeholder "replacement"
    When these Plexus commands are executed on node "{{replacement}}"
      """
      CREATE SUBSCRIPTION promoted TO accepted;
      """
    And 64 http payloads with distinct tenants and sequence 1 are acknowledged by node "{{replacement}}" with host "long-catalog-{{test_id}}.example.com" path "/events"
    Then the relay subscription does not receive a payload within "2s"
    When http payload is acknowledged within "60s" by node "{{replacement}}" with host "long-catalog-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"tenant-0000","seq":2}
      """
    And http payload is acknowledged within "60s" by node "{{replacement}}" with host "long-catalog-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"tenant-0063","seq":2}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "seq":2,"tenant":"tenant-0000"
      "seq":2,"tenant":"tenant-0063"
      """
