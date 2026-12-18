Feature: Startup and admission follow cluster progress

  Scenario: A bootstrap node starts without waiting for the gossip round
    Given node-1 starts with gossip-interval = 10s
    And a 1 node nervix cluster is started while timing it
    Then the last cluster operation completes within "12s"
    And node "node-1" eventually reports raft voters "node-1"

  Scenario: A bootstrap node reports the first signing key failure at startup
    Given the first cluster signing key on node "node-1" fails to load once
    When node-1 attempts to bootstrap a cluster
    Then node "node-1" refused to start because "failed to import the cluster private key"

  Scenario: A new voter can take work as soon as it joins three running nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id I64 );
      CREATE RELAY member_input SCHEMA event UNPARAMETRIZED;
      CREATE RELAY member_output SCHEMA event UNPARAMETRIZED;
      CREATE JUNCTION member_route FROM member_input UNPARAMETRIZED TO member_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When node "node-4" attempts to join while timing it
    Then node "node-4" joined the cluster
    And the last cluster operation completes within "12s"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION member_route ONTO NODE node-4 IGNORE PREFERENCES;
      """
    Then within "20s" of joining node "node-4" reports status containing "kind=junction name=member_route owner=node-4"

  Scenario: Idle membership ignores subscriptions opening and closing
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id I64 );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      START;
      """
    Then node "node-1" runs no maintenance pass for "3s"
    And membership stays quiet while subscriptions on node "node-3" open and close for "5s"
