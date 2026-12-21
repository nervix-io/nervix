@shutdown_qualification
Feature: A node stops at once when one of its local databases cannot read, write or sync

  A node keeps its Models, the runtime state of its graph nodes and its consensus replica in two
  local databases. When one of them fails to read, write or sync, what the disk holds is uncertain,
  so the node saves, drains and hands off nothing more: the process exits with status 1 at once,
  names the failed database, store and operation, and its next start recovers from what really
  reached the disk. Its peers carry on through their ordinary liveness.

  Scenario Outline: A node whose database fails as it starts exits at once
    When a nervix-server process is started with environment variable "NERVIX_TEST_LOCAL_DATABASE_FAILURE" set to "<operation>"
    Then the server process exits with status 1
    And the server process log contains "fatal failure requires immediate process exit: cause=<cause>"

    Examples:
      | operation                  | cause                                                    |
      | node:registry:open         | local node database failed to open the registry          |
      | node:runtime_state:open    | local node database failed to open runtime state         |
      | node:runtime_state:read    | local node database failed to read runtime state         |
      | consensus:engine:open      | local consensus database failed to open the database     |

  Scenario: A follower whose node database fails a write leaves the cluster serving
    Given a 3 node process cluster can fail local database operation "node:registry:write"
    And a follower of the server process cluster is saved as placeholder "failed"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the next armed local database operation of process node "{{failed}}" fails
    And these Plexus commands are executed on the server process cluster
      """
      CREATE SCHEMA written ( seq I64 );
      """
    Then process node "{{failed}}" exits with failure within "20s" after the database trigger
    And the process log of node "{{failed}}" contains "fatal failure requires immediate process exit: cause=local node database failed to write the registry"
    And the process log of node "{{failed}}" does not contain "shutdown save phase"
    When these Plexus commands are executed on the server process cluster
      """
      CREATE SCHEMA served ( seq I64 );
      """
    Then the server process cluster has schema "served"
    When server process node "{{failed}}" restarts from its existing database
    Then the server process cluster has schema "written"
    And the server process cluster has schema "served"

  Scenario Outline: A failed checkpoint sync stops the node and leaves the saved row uncertain
    Given a <nodes> node process cluster snapshots runtime state every "1s" and can fail local database operation "node:runtime_state:sync"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY saved_events SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge database-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_input ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR receive_event FROM event_input MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO saved_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    When the next armed local database operation of process node "<node>" fails
    And this HTTP payload is accepted on process node "<node>" at host "database-{{test_id}}.example.com" and path "/events"
      """
      {"seq":314159}
      """
    Then process node "<node>" exits with failure within "20s" after the database trigger
    And the process log of node "<node>" contains "fatal failure requires immediate process exit: cause=local node database failed to sync runtime state"
    When server process node "<node>" restarts from its existing database
    Then the process cluster reads either no saved row or the saved row with sequence 314159

    Examples:
      | nodes | node   |
      | 1     | node-1 |

  Scenario: A checkpoint write that fails while the node saves its work ends the save at once
    # No periodic snapshot writes the row first, so the save is the next runtime state write.
    Given a 1 node process cluster snapshots runtime state every "300s" and can fail local database operation "node:runtime_state:write"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY saved_events SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge database-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_input ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR receive_event FROM event_input MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO saved_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    When this HTTP payload is accepted on process node "node-1" at host "database-{{test_id}}.example.com" and path "/events"
      """
      {"seq":271828}
      """
    And the next armed local database operation of process node "node-1" fails
    And server process node "node-1" receives SIGTERM
    Then process node "node-1" exits with failure within "28s" after the database trigger
    And the process log of node "node-1" contains "fatal failure requires immediate process exit: cause=local node database failed to write runtime state"
    And the process log of node "node-1" does not contain "shutdown save phase finished outcome=Completed"
    When server process node "node-1" restarts from its existing database
    Then the process cluster reads either no saved row or the saved row with sequence 271828

  Scenario: A node whose database cannot sync as it closes exits with failure after its save
    Given a 1 node process cluster can fail local database operation "node:engine:close"
    When the next armed local database operation of process node "node-1" fails
    And server process node "node-1" receives SIGTERM
    Then process node "node-1" exits with failure within "28s" after the database trigger
    And the process log of node "node-1" contains "shutdown save phase finished outcome=Completed"
    And the process log of node "node-1" contains "fatal failure requires immediate process exit: cause=local node database failed to close the database"

  Scenario: A background failure of the node database stops an idle follower at once
    Given a 3 node process cluster can break a flush of its node database
    And a follower of the server process cluster is saved as placeholder "failed"
    When the node database of process node "{{failed}}" fails in its background work
    Then process node "{{failed}}" exits with failure within "20s" after the database trigger
    And the process log of node "{{failed}}" contains "fatal failure requires immediate process exit: cause=local node database failed in background work"
    When these Plexus commands are executed on the server process cluster
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA served ( seq I64 );
      """
    Then the server process cluster has schema "served"
    When server process node "{{failed}}" restarts from its existing database
    Then the server process cluster has schema "served"

  Scenario: A follower whose consensus log write fails stops while the cluster commits
    Given a 3 node process cluster can fail local database operation "consensus:consensus_log:write"
    And a follower of the server process cluster is saved as placeholder "failed"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the next armed local database operation of process node "{{failed}}" fails
    And these Plexus commands are executed on the server process cluster
      """
      CREATE SCHEMA committed ( seq I64 );
      """
    Then process node "{{failed}}" exits with failure within "20s" after the database trigger
    And the process log of node "{{failed}}" contains "fatal failure requires immediate process exit: cause=local consensus database failed to write the consensus log"
    And the server process cluster has schema "committed"
    When server process node "{{failed}}" restarts from its existing database
    Then the server process cluster has schema "committed"

  Scenario: A read that finds nothing is an answer, not a failure
    Given a 1 node process cluster uses the fatal shutdown default
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then the server process cluster has no schema "absent"
    When these Plexus commands are executed on the server process cluster
      """
      CREATE SCHEMA present ( seq I64 );
      """
    Then the server process cluster has schema "present"
    And the process log of node "node-1" does not contain "fatal failure requires immediate process exit"
