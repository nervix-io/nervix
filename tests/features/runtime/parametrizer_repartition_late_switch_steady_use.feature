@parametrizer_repartition
Feature: A customer in steady use while a new partition count goes from server to server

  # Each node installs a new count by itself. Every scenario holds that installation back on node-2,
  # so node-1, which runs the partitions of the parametrizer, already has eight of them while
  # node-2 still runs the plan with four. A customer who goes on sending to node-2 meanwhile must
  # not be expired by the new plan before node-2 switches and its waiting activity arrives.

  Background:
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And entity gate deadline is configured as "3s"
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
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 8s PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge switch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TIMESTAMP NOW
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 30m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION seen TO unique_events;
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"upsilon","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"upsilon" | "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE PARAMETRIZER by_tenant;
      DESCRIBE RELAY events;
      """

  # gamma sends a record every two seconds while node-2 is paused for longer than the 8s TTL.
  Scenario: A customer in steady use is remembered although one server switches late
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY unique_events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_events ONTO NODE node-2 IGNORE PREFERENCES;
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":1
      """
    And the relay subscription does not receive a payload within "2s"
    When runtime installation on node "node-2" is paused
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then node "node-2" reaches its runtime installation pause
    When physical time passes for "4s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":2}
      """
    And physical time passes for "6s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":3}
      """
    And physical time passes for "6s"
    When runtime installation on node "node-2" is released
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":2
      "tenant":"gamma" | "seq":3
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":9}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":9
      """
    And the relay subscription does not receive a payload within "2s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    Then the relay subscription does not receive a payload within "4s"

  Scenario: A customer in steady use is remembered when all servers switch at once
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY unique_events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_events ONTO NODE node-2 IGNORE PREFERENCES;
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":1
      """
    And the relay subscription does not receive a payload within "2s"
    When these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":2
      """
    And the relay subscription does not receive a payload within "2s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":3
      """
    And the relay subscription does not receive a payload within "2s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":4
      """
    And the relay subscription does not receive a payload within "2s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":5}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":5
      """
    And the relay subscription does not receive a payload within "2s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":6}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":6
      """
    And the relay subscription does not receive a payload within "2s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":7}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":7
      """
    And the relay subscription does not receive a payload within "2s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":8}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":8
      """
    And the relay subscription does not receive a payload within "2s"
    And the background Plexus execution succeeds
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":9}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":9
      """
    And the relay subscription does not receive a payload within "2s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    Then the relay subscription does not receive a payload within "4s"
