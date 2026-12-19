Feature: Registry admission

  A server builds its registry from one revision the cluster confirmed, after it has caught up with
  a majority since it started. Until then, a read it answers itself waits for that revision instead
  of answering from the graph definitions it held when it stopped, and the cluster diagnostics
  answer at once.

  Scenario Outline: A restart during catch-up sees one committed set of domains after <recovery>
    Given <snapshots>
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}}_orders;
      USE {{domain}}_orders;
      CREATE SCHEMA order_event ( value U32 );
      CREATE RELAY order_events SCHEMA order_event UNPARAMETRIZED LABELS { 'step' = 'before' };
      CREATE UNPACED DOMAIN {{domain}}_billing;
      USE {{domain}}_billing;
      CREATE SCHEMA billing_event ( value U32 );
      CREATE RELAY billing_events SCHEMA billing_event UNPARAMETRIZED LABELS { 'step' = 'before' };
      CREATE UNPACED DOMAIN {{domain}}_retired;
      USE {{domain}}_retired;
      CREATE SCHEMA retired_event ( value U32 );
      CREATE RELAY retired_events SCHEMA retired_event UNPARAMETRIZED;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "returning"
    Given node "{{returning}}" raft log head is saved before stop
    When node "{{returning}}" is stopped
    And these Plexus commands are executed on the leader node
      """
      USE {{domain}}_orders;
      SET LABELS ON RELAY order_events { 'step' = 'after' };
      USE {{domain}}_billing;
      SET LABELS ON RELAY billing_events { 'step' = 'after' };
      USE {{domain}}_retired;
      DROP RELAY retired_events;
      DROP SCHEMA retired_event;
      CREATE UNPACED DOMAIN {{domain}}_new;
      USE {{domain}}_new;
      CREATE SCHEMA new_event ( value U32 );
      CREATE RELAY new_events SCHEMA new_event UNPARAMETRIZED;
      SET LABELS ON RELAY new_events { 'step' = '1' };
      SET LABELS ON RELAY new_events { 'step' = '2' };
      SET LABELS ON RELAY new_events { 'step' = '3' };
      SET LABELS ON RELAY new_events { 'step' = '4' };
      SET LABELS ON RELAY new_events { 'step' = '5' };
      SET LABELS ON RELAY new_events { 'step' = '6' };
      """
    Then <log>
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
      USE {{domain}}_orders;
      """
    And client "reader" begins executing these Plexus commands in the background
      """
      SHOW CREATE RELAY order_events;
      """
    Then the background Plexus execution is still running after "5s"
    When these Plexus commands are executed on the leader node
      """
      USE {{domain}}_orders;
      SET LABELS ON RELAY order_events { 'step' = 'latest' };
      """
    And consensus connectivity for node "{{returning}}" is restored
    Then within "120s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      'step' = 'latest'
      """
    When client "reader" executes these Plexus commands
      """
      USE {{domain}}_billing;
      SHOW CREATE RELAY billing_events;
      """
    Then the last command output contains
      """
      'step' = 'after'
      """
    When client "reader" executes these Plexus commands
      """
      USE {{domain}}_new;
      SHOW CREATE RELAY new_events;
      """
    Then the last command output contains
      """
      CREATE RELAY new_events
      """
    When client "reader" selects domain "{{domain}}_retired"
    And client "reader" fails to execute these Plexus commands
      """
      SHOW CREATE RELAY retired_events;
      """
    Then the last command error contains
      """
      relay 'retired_events' does not exist in domain '{{domain}}_retired'
      """

    Examples:
      | recovery   | snapshots                                                        | log                                                                                              |
      | log replay | raft snapshots after 1000 entries retaining 1000 covered entries | the leader node still holds its raft log beyond stopped node "{{returning}}"                     |
      | a snapshot | raft snapshots after 8 entries retaining 2 covered entries       | within "60s" the leader node has purged its covered raft log beyond stopped node "{{returning}}" |

  Scenario: A whole one-node cluster restarted after changes to two domains sees the committed set
    Given the production sticky scheduler is configured
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}}_orders;
      USE {{domain}}_orders;
      CREATE SCHEMA order_event ( value U32 );
      CREATE RELAY order_events SCHEMA order_event UNPARAMETRIZED LABELS { 'step' = 'before' };
      CREATE UNPACED DOMAIN {{domain}}_retired;
      USE {{domain}}_retired;
      CREATE SCHEMA retired_event ( value U32 );
      CREATE RELAY retired_events SCHEMA retired_event UNPARAMETRIZED;
      """
    When these Plexus commands are executed on the leader node
      """
      USE {{domain}}_orders;
      SET LABELS ON RELAY order_events { 'step' = 'after' };
      USE {{domain}}_retired;
      DROP RELAY retired_events;
      DROP SCHEMA retired_event;
      """
    When node "node-1" is stopped
    And node "node-1" is started
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      USE {{domain}}_orders;
      SHOW CREATE RELAY order_events;
      """
    Then the last command output contains
      """
      'step' = 'after'
      """
    When client "reader" selects domain "{{domain}}_retired"
    And client "reader" fails to execute these Plexus commands
      """
      SHOW CREATE RELAY retired_events;
      """
    Then the last command error contains
      """
      relay 'retired_events' does not exist in domain '{{domain}}_retired'
      """
