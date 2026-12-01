Feature: Drop node

  Scenario: A stopped node can be removed from cluster membership
    Given a 3 node nervix cluster is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports status containing "raft member 'node-3' is not currently visible in gossip"
    And node "node-1" eventually reports status containing "raft member 'node-3' is marked unavailable"
    And node "node-2" eventually reports status containing "raft member 'node-3' is marked unavailable"
    When these Plexus commands are executed through the client on node "node-1"
      """
      DROP NODE node-3;
      """
    Then node "node-1" eventually reports raft voters "node-1,node-2"

  # node-2 takes no work over from node-3, so every unit of node-3 comes to node-1. It is free to
  # take work again once node-3 is dropped, and the units stay on node-1 all the same.
  Scenario: Dropping a stopped node leaves the units of an active domain where they run
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY received SCHEMA event UNPARAMETRIZED;
      CREATE RELAY kept SCHEMA event UNPARAMETRIZED;
      CREATE JUNCTION keep FROM received UNPARAMETRIZED TO kept INHERIT ALL FLUSH IMMEDIATE;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/drop';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO received INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      RELOCATE JUNCTION keep ONTO NODE node-3 IGNORE PREFERENCES;
      CORDON NODE node-2;
      """
    Then within "30s" node "node-1" eventually reports scheduled "junction" "keep" owner "node-3"
    When node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports status containing "raft member 'node-3' is marked unavailable"
    And within "60s" node "node-1" reports no scheduled work on "node-3"
    And within "30s" node "node-1" eventually reports scheduled "junction" "keep" owner "node-1"
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      DROP NODE node-3;
      """
    Then node "node-1" eventually reports raft voters "node-1,node-2"
    And within "30s" node "node-1" eventually reports scheduled "junction" "keep" owner "node-1"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION kept_seen TO kept;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/drop"
      """
      {"id":"after-drop"}
      """
    And within "20s" the relay subscription receives a payload
      """
      "id":"after-drop"
      """

  Scenario: A live node cannot be removed from cluster membership
    Given a 3 node nervix cluster is started
    When these Plexus commands fail through the client on node "node-1" with "cannot drop live node 'node-2'"
      """
      DROP NODE node-2;
      """
    Then node "node-1" eventually reports raft voters "node-1,node-2,node-3"
