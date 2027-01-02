Feature: A backup made while keys move holds every branch
  While a parametrizer's partition count changes, the partitions of the new count take their keys
  over from the partitions of the previous count, with or without a record, and materialized relays
  take the rows over in the same way. A backup's pause stops the records, not the change. The nodes
  copy their state one beside the other, never at one instant, so a key could change nodes between
  two copies. The archive keeps one copy of every branch and its state, and the change goes on once
  the domain runs again.

  # Eight partitions leave "eta" and "gamma" where they are and move "xi" from partition 0 to 4,
  # "beta" from 1 to 5, "lambda" from 2 to 6 and "kappa" from 3 to 7. node-1 runs every unit of the
  # first count and node-2 every unit the change adds, so every key that moves changes nodes.
  Scenario Outline: A paused backup saves each key once when <kind> "<name>" takes keys over between the copies of <early> and <late>
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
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
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge backup-moving-keys-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec TIMESTAMP NOW
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 30m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION source_unique TO unique_events;
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"eta" | "seq":1
      "tenant":"gamma" | "seq":1
      "tenant":"xi" | "seq":1
      "tenant":"beta" | "seq":1
      "tenant":"lambda" | "seq":1
      "tenant":"kappa" | "seq":1
      """
    When http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","tier":"gold"}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"gamma","tier":"tin"}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"xi","tier":"zinc"}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"bronze"}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"lambda","tier":"lead"}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"kappa","tier":"silver"}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","tier":"tin"}}
      {"branch":{"tenant":"xi"},"fields":{"tenant":"xi","tier":"zinc"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      {"branch":{"tenant":"lambda"},"fields":{"tenant":"lambda","tier":"lead"}}
      {"branch":{"tenant":"kappa"},"fields":{"tenant":"kappa","tier":"silver"}}
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      CORDON NODE node-1;
      """
    Given the takeovers of moved keys by <kind> "<name>" are held back
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then a takeover of moved keys by <kind> "<name>" is held back
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      parametrizer by_tenant partition 0: owner=node-1 held=<staying> claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner=node-1 held=<staying> claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner=node-1 held=<staying> claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 3: owner=node-1 held=<staying> claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 4: owner=node-2 held=0 claiming=0 waiting=0 claimed=<taken>
      parametrizer by_tenant partition 5: owner=node-2 held=0 claiming=0 waiting=0 claimed=<taken>
      parametrizer by_tenant partition 6: owner=node-2 held=0 claiming=0 waiting=0 claimed=<taken>
      parametrizer by_tenant partition 7: owner=node-2 held=0 claiming=0 waiting=0 claimed=<taken>
      """
    Given node "<late>" will wait before its copy for a backup of domain "{{domain}}"
    And node "<early>" is watched for its copy for a backup of domain "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    When the CLI begins backing up "domain {{domain}} --timeout 120s" from node "{{leader}}" into "moving.nvxb" in the background
    Then node "<late>" waits before its copy for the backup of domain "{{domain}}"
    And node "<early>" has made its copy for the backup of domain "{{domain}}"
    When the takeovers of moved keys by <kind> "<name>" go on
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      <kind> <name> partition 4: owner=node-2 held=0 claiming=0 waiting=0 claimed=<claimed_during_capture>
      """
    # Keep the late copy held while the early copy and the takeover state are in place.
    And the background CLI backup remains pending for "3s"
    When node "<late>" begins its copy for the backup of domain "{{domain}}"
    Then within "120s" the background CLI backup finishes
    And the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "moving.nvxb" as json
    Then the described backup holds 6 "branch_lifecycle" entries of "by_tenant" across all partitions
    And the described backup holds 6 "materialized_relay" entries of "profiles" across all partitions
    And the described backup has exactly 6 "deduplicator" state sections
    # The domain runs again: it still knows every record, and the change goes on to its end. The
    # commands that cordoned node-1 ended the session of the first subscription.
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION source_after_backup TO unique_events;
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    And http payload is posted to host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"xi" | "seq":2
      "tenant":"kappa" | "seq":2
      """
    And the relay subscription does not receive a payload within "1s"
    And within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","tier":"tin"}}
      {"branch":{"tenant":"xi"},"fields":{"tenant":"xi","tier":"zinc"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      {"branch":{"tenant":"lambda"},"fields":{"tenant":"lambda","tier":"lead"}}
      {"branch":{"tenant":"kappa"},"fields":{"tenant":"kappa","tier":"silver"}}
      """
    Given the cluster is replaced by a fresh 3 node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    When the CLI restores "domain {{domain}} --as {{domain}}_copy --resume" from "moving.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}_copy" with 0 resource versions and 18 models
    And the CLI restore reports domain "{{domain}}_copy" as "RUNNING" at start version 1
    And the CLI restore reports no warnings
    Given the active domain is "{{domain}}_copy"
    Then within "60s" node "restored-1" accepts http payload for host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"probe","seq":1}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_unique TO unique_events;
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":2}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":2}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":3}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":2}
      """
    And http payload is posted to node "restored-1" with host "backup-moving-keys-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":3}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"eta" | "seq":2
      "tenant":"gamma" | "seq":2
      "tenant":"xi" | "seq":3
      "tenant":"beta" | "seq":2
      "tenant":"lambda" | "seq":2
      "tenant":"kappa" | "seq":3
      """
    And the relay subscription does not receive a payload within "1s"
    And within "60s" node "restored-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","tier":"tin"}}
      {"branch":{"tenant":"xi"},"fields":{"tenant":"xi","tier":"zinc"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      {"branch":{"tenant":"lambda"},"fields":{"tenant":"lambda","tier":"lead"}}
      {"branch":{"tenant":"kappa"},"fields":{"tenant":"kappa","tier":"silver"}}
      """

    # The parametrizer's partitions take the branches over; the deduplicator's state stays with the
    # partition that has it until a record needs it.
    Examples:
      | kind         | name      | staying | taken | early  | late   | claimed_during_capture |
      | parametrizer | by_tenant | 1       | 0     | node-2 | node-1 | 0                      |
      | parametrizer | by_tenant | 1       | 0     | node-1 | node-2 | 1                      |

    # The branches moved before the backup began. A relay claim already at the takeover barrier
    # can install its row after the early copy and keeps the former row available for the late copy.
    Examples:
      | kind  | name     | staying | taken | early  | late   | claimed_during_capture |
      | relay | profiles | 0       | 1     | node-2 | node-1 | 1                      |
      | relay | profiles | 0       | 1     | node-1 | node-2 | 1                      |
