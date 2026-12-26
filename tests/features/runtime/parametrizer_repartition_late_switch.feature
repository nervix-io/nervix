@parametrizer_repartition
Feature: A customer who first appears while a new partition count goes from server to server

  # Each node installs a new count by itself. Every scenario holds that installation back on node-2,
  # so node-1, which runs the partitions of the parametrizer, already has the new partition count
  # while node-2 still runs the old plan. A customer whose first record reaches node-2 during that
  # window must still be remembered once every server has switched.
  #
  # All customers named here lie in partition 1 of four. With eight, gamma stays there, and beta,
  # zeta and upsilon lie in partition 5. The five customers that follow take the numbers a branch
  # lost in the switch would have had, so no two lifetimes are mistaken for each other.

  Background:
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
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
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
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

  # The deduplicator has seen the customer's first record, so the same record is dropped later.
  Scenario: A customer who stays in the partition is remembered
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY unique_events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_events ONTO NODE node-2 IGNORE PREFERENCES;
      """
    When runtime installation on node "node-2" is paused
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then node "node-2" reaches its runtime installation pause
    And the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And physical time passes for "2s"
    When runtime installation on node "node-2" is released
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":1
      """
    And the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"one","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"two","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"three","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"four","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"one" | "seq":1
      "tenant":"two" | "seq":1
      "tenant":"three" | "seq":1
      "tenant":"four" | "seq":1
      "tenant":"zeta" | "seq":1
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    Then the relay subscription does not receive a payload within "20s"

  Scenario: A customer whom the new count moves is remembered
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY unique_events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_events ONTO NODE node-2 IGNORE PREFERENCES;
      """
    When runtime installation on node "node-2" is paused
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then node "node-2" reaches its runtime installation pause
    And the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And physical time passes for "2s"
    When runtime installation on node "node-2" is released
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":1
      """
    And the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"one","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"two","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"three","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"four","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"one" | "seq":1
      "tenant":"two" | "seq":1
      "tenant":"three" | "seq":1
      "tenant":"four" | "seq":1
      "tenant":"zeta" | "seq":1
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then the relay subscription does not receive a payload within "20s"

  Scenario: The rows of customers who first appear during the switch stay
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY unique_events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_events ONTO NODE node-2 IGNORE PREFERENCES;
      """
    When runtime installation on node "node-2" is paused
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then node "node-2" reaches its runtime installation pause
    And the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And physical time passes for "2s"
    When runtime installation on node "node-2" is released
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":1
      "tenant":"beta" | "seq":1
      """
    And the relay subscription does not receive a payload within "5s"
    When these Plexus commands are executed on the leader node
      """
      SHOW RELAY events MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output contains
      """
      "value": "upsilon"
      """
    And the last command output contains
      """
      "value": "gamma"
      """
    And the last command output contains
      """
      "value": "beta"
      """

  # Shrinking the partition count keeps customers whose first record reaches a late server,
  # including a customer whose former partition disappears in the new count.
  Scenario: Customers who first appear during a partition shrink are remembered
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY unique_events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_events ONTO NODE node-2 IGNORE PREFERENCES;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 8
      partition epoch: 2
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"upsilon","seq":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"upsilon" | "seq":2
      """
    When runtime installation on node "node-2" is paused
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    Then node "node-2" reaches its runtime installation pause
    And the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And physical time passes for "2s"
    When runtime installation on node "node-2" is released
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":1
      "tenant":"beta" | "seq":1
      """
    And the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"one","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"two","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"three","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"four","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"one" | "seq":1
      "tenant":"two" | "seq":1
      "tenant":"three" | "seq":1
      "tenant":"four" | "seq":1
      "tenant":"zeta" | "seq":1
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then the relay subscription does not receive a payload within "20s"

  # The same steps with one difference: the customers' first records arrive before the change.
  Scenario: Customers and rows from before the change are remembered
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
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":1
      "tenant":"beta" | "seq":1
      """
    When runtime installation on node "node-2" is paused
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then node "node-2" reaches its runtime installation pause
    And the relay subscription does not receive a payload within "5s"
    When runtime installation on node "node-2" is released
    Then the background Plexus execution succeeds
    And the relay subscription does not receive a payload within "5s"
    When these Plexus commands are executed on the leader node
      """
      SHOW RELAY events MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last command output contains
      """
      "value": "upsilon"
      """
    And the last command output contains
      """
      "value": "gamma"
      """
    And the last command output contains
      """
      "value": "beta"
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"one","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"two","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"three","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"four","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"one" | "seq":1
      "tenant":"two" | "seq":1
      "tenant":"three" | "seq":1
      "tenant":"four" | "seq":1
      "tenant":"zeta" | "seq":1
      """
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then the relay subscription does not receive a payload within "20s"

  # Here node-1 runs the relays and the deduplicator too, with the new count installed.
  Scenario: The first records of customers arrive where the new count is installed already
    When runtime installation on node "node-2" is paused
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then node "node-2" reaches its runtime installation pause
    And the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And http payload is posted to node "node-2" with host "switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    When runtime installation on node "node-2" is released
    Then the background Plexus execution succeeds
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "seq":1
      "tenant":"beta" | "seq":1
      """
