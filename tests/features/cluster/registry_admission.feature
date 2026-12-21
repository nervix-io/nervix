Feature: Registry admission

  A server builds its registry from one revision the cluster confirmed, after it has caught up with
  a majority since it started. Until then, a read it answers itself waits for that revision instead
  of answering from the graph definitions it held when it stopped, and the cluster diagnostics
  answer at once. A server killed while it builds the registry keeps nothing of the build, and its
  next start builds the registry again from one revision.

  Scenario Outline: A restart during catch-up sees one committed set of domains after <recovery>
    Given <snapshots>
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is saved as placeholder "base"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_orders;
      CREATE UNPACED DOMAIN {{base}}_billing;
      CREATE UNPACED DOMAIN {{base}}_retired;
      """
    Given the active domain is "{{base}}_orders"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA order_event ( value U32 );
      CREATE RELAY order_events SCHEMA order_event UNPARAMETRIZED LABELS { 'step' = 'before' };
      """
    Given the active domain is "{{base}}_billing"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA billing_event ( value U32 );
      CREATE RELAY billing_events SCHEMA billing_event UNPARAMETRIZED LABELS { 'step' = 'before' };
      """
    Given the active domain is "{{base}}_retired"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA retired_event ( value U32 );
      CREATE RELAY retired_events SCHEMA retired_event UNPARAMETRIZED;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "returning"
    When the CLI backs up "domain {{base}}_orders" from node "{{leader}}" into "orders.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{base}}_orders"
    And the path of backup archive "orders.nvxb" is saved as placeholder "archive"
    Given node "{{returning}}" raft log head is saved before stop
    When node "{{returning}}" is stopped
    Given the active domain is "{{base}}_orders"
    When these Plexus commands are executed on node "{{leader}}"
      """
      SET LABELS ON RELAY order_events { 'step' = 'after' };
      """
    Given the active domain is "{{base}}_billing"
    When these Plexus commands are executed on node "{{leader}}"
      """
      SET LABELS ON RELAY billing_events { 'step' = 'after' };
      """
    Given the active domain is "{{base}}_retired"
    When these Plexus commands are executed on node "{{leader}}"
      """
      DROP RELAY retired_events;
      DROP SCHEMA retired_event;
      CREATE UNPACED DOMAIN {{base}}_new;
      """
    Given the active domain is "{{base}}_new"
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE SCHEMA new_event ( value U32 );
      CREATE RELAY new_events SCHEMA new_event UNPARAMETRIZED;
      SET LABELS ON RELAY new_events { 'step' = '1' };
      SET LABELS ON RELAY new_events { 'step' = '2' };
      SET LABELS ON RELAY new_events { 'step' = '3' };
      SET LABELS ON RELAY new_events { 'step' = '4' };
      SET LABELS ON RELAY new_events { 'step' = '5' };
      SET LABELS ON RELAY new_events { 'step' = '6' };
      """
    And the CLI executes "RESTORE DOMAIN {{base}}_orders AS {{base}}_restored FROM '{{archive}}';" on node "{{leader}}"
    Then the CLI output contains "restored domain '{{base}}_orders' as '{{base}}_restored'"
    And <log>
    When node "{{returning}}" is started while consensus connectivity is blocked
    Then node "{{returning}}" eventually reports interconnect to "{{leader}}" as "connected"
    When these Plexus commands are executed on node "{{returning}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      raft.id: {{returning}}
      """
    Given client "reader" is connected to node "{{returning}}"
    When client "reader" executes these Plexus commands
      """
      USE {{base}}_orders;
      """
    And client "reader" begins executing these Plexus commands in the background
      """
      SHOW CREATE RELAY order_events;
      """
    Then the background Plexus execution is still running after "5s"
    Given the active domain is "{{base}}_orders"
    When these Plexus commands begin executing in the background on node "{{leader}}" as "latest"
      """
      SET LABELS ON RELAY order_events { 'step' = 'latest' };
      """
    Then within "60s" node "{{leader}}" eventually reports describe relay as 'labels: {"step":"latest"}'
      """
      DESCRIBE RELAY order_events;
      """
    When consensus connectivity for node "{{returning}}" is restored
    Then within "120s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      'step' = 'latest'
      """
    And within "120s" background Plexus execution "latest" reaches a successful outcome
    When client "reader" executes these Plexus commands
      """
      USE {{base}}_billing;
      SHOW CREATE RELAY billing_events;
      """
    Then the last command output contains
      """
      'step' = 'after'
      """
    When client "reader" executes these Plexus commands
      """
      USE {{base}}_new;
      SHOW CREATE RELAY new_events;
      """
    Then the last command output contains
      """
      CREATE RELAY new_events
      """
    When client "reader" executes these Plexus commands
      """
      USE {{base}}_restored;
      SHOW CREATE RELAY order_events;
      """
    Then the last command output contains
      """
      'step' = 'before'
      """
    When client "reader" selects domain "{{base}}_retired"
    And client "reader" fails to execute these Plexus commands
      """
      SHOW CREATE RELAY retired_events;
      """
    Then the last command error contains
      """
      relay 'retired_events' does not exist in domain '{{base}}_retired'
      """

    Examples:
      | recovery   | snapshots                                                        | log                                                                                              |
      | log replay | raft snapshots after 1000 entries retaining 1000 covered entries | the leader node still holds its raft log beyond stopped node "{{returning}}"                     |
      | a snapshot | raft snapshots after 8 entries retaining 2 covered entries       | within "60s" the leader node has purged its covered raft log beyond stopped node "{{returning}}" |

  Scenario: A whole one-node cluster restarted after changes to two domains sees the committed set
    Given the production sticky scheduler is configured
    And a 1 node nervix cluster is started
    And the active domain is saved as placeholder "base"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_orders;
      CREATE UNPACED DOMAIN {{base}}_retired;
      """
    Given the active domain is "{{base}}_orders"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA order_event ( value U32 );
      CREATE RELAY order_events SCHEMA order_event UNPARAMETRIZED LABELS { 'step' = 'before' };
      """
    Given the active domain is "{{base}}_retired"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA retired_event ( value U32 );
      CREATE RELAY retired_events SCHEMA retired_event UNPARAMETRIZED;
      """
    Given the active domain is "{{base}}_orders"
    When these Plexus commands are executed on the leader node
      """
      SET LABELS ON RELAY order_events { 'step' = 'after' };
      """
    Given the active domain is "{{base}}_retired"
    When these Plexus commands are executed on the leader node
      """
      DROP RELAY retired_events;
      DROP SCHEMA retired_event;
      """
    When node "node-1" is stopped
    And node "node-1" is started
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      USE {{base}}_orders;
      SHOW CREATE RELAY order_events;
      """
    Then the last command output contains
      """
      'step' = 'after'
      """
    When client "reader" selects domain "{{base}}_retired"
    And client "reader" fails to execute these Plexus commands
      """
      SHOW CREATE RELAY retired_events;
      """
    Then the last command error contains
      """
      relay 'retired_events' does not exist in domain '{{base}}_retired'
      """

  Scenario: A one-node cluster restarted with no domains serves the first domain created after it
    Given the production sticky scheduler is configured
    And a 1 node nervix cluster is started
    When node "node-1" is stopped
    And node "node-1" is started
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA first_event ( value U32 );
      CREATE RELAY first_events SCHEMA first_event UNPARAMETRIZED;
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      USE {{domain}};
      SHOW CREATE RELAY first_events;
      """
    Then the last command output contains
      """
      CREATE RELAY first_events
      """

  Scenario: A server killed while it builds its registry between two domains answers from one revision after it starts again
    Given a 3 node nervix-server process cluster is started with registry view build holds
    And the active domain is saved as placeholder "base"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_orders;
      CREATE UNPACED DOMAIN {{base}}_billing;
      """
    Given the active domain is "{{base}}_orders"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE SCHEMA order_event ( value U32 );
      CREATE RELAY order_events SCHEMA order_event UNPARAMETRIZED LABELS { 'step' = 'before' };
      """
    Given the active domain is "{{base}}_billing"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE SCHEMA billing_event ( value U32 );
      CREATE RELAY billing_events SCHEMA billing_event UNPARAMETRIZED LABELS { 'step' = 'before' };
      """
    Given the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "returning"
    When server process node "{{returning}}" receives SIGKILL
    Then server process node "{{returning}}" is terminated by SIGKILL
    Given the active domain is "{{base}}_orders"
    When these Plexus commands are executed on the server process cluster
      """
      SET LABELS ON RELAY order_events { 'step' = 'after' };
      """
    Given the active domain is "{{base}}_billing"
    When these Plexus commands are executed on the server process cluster
      """
      SET LABELS ON RELAY billing_events { 'step' = 'after' };
      """
    When server process node "{{returning}}" restarts from its existing database and holds its registry view build between two domains
    And server process node "{{returning}}" receives SIGKILL
    Then server process node "{{returning}}" is terminated by SIGKILL
    When server process node "{{returning}}" restarts from its existing database
    Given client "reader" is connected to server process node "{{returning}}"
    When client "reader" executes these Plexus commands
      """
      USE {{base}}_orders;
      SHOW CREATE RELAY order_events;
      """
    Then the last command output contains
      """
      'step' = 'after'
      """
    When client "reader" executes these Plexus commands
      """
      USE {{base}}_billing;
      SHOW CREATE RELAY billing_events;
      """
    Then the last command output contains
      """
      'step' = 'after'
      """
