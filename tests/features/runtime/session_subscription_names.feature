Feature: Named session subscriptions
  Scenario Outline: Named subscriptions span domains and unsubscribe by name
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UNPACED DOMAIN secondary_{{test_id}};
      """
    When these Plexus commands are executed on the active session
      """
      CREATE SCHEMA event ( value STRING );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      START;
      CREATE SUBSCRIPTION primary_events TO events;
      """
    Then the last command output contains
      """
      created subscription 'primary_events' in domain '{{domain}}'
      """
    When the active session targets domain "secondary_{{test_id}}"
    And these Plexus commands are executed on the active session
      """
      CREATE SCHEMA event ( value STRING );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      START;
      CREATE SUBSCRIPTION secondary_events TO events;
      """
    Then the last command output contains
      """
      created subscription 'secondary_events' in domain 'secondary_{{test_id}}'
      """
    When these Plexus commands fail on the active session
      """
      CREATE SUBSCRIPTION primary_events TO events;
      """
    Then the last command error contains
      """
      session subscription 'primary_events' already exists
      """
    When these Plexus commands are executed on the active session
      """
      DELETE SUBSCRIPTION primary_events;
      """
    Then the last command output contains
      """
      deleted subscription 'primary_events' from domain '{{domain}}'
      """
    When these Plexus commands are executed on the active session
      """
      CREATE SUBSCRIPTION primary_events TO events;
      """
    Then the last command output contains
      """
      created subscription 'primary_events' in domain 'secondary_{{test_id}}'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Subscription requests naming a relay or a subscription that does not exist are refused
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail on the active session
      """
      CREATE SUBSCRIPTION ghost_events TO ghost_relay;
      """
    Then the last command error contains
      """
      stream 'ghost_relay' does not exist in domain '{{domain}}'
      """
    When these Plexus commands fail on the active session
      """
      DELETE SUBSCRIPTION ghost_events;
      """
    Then the last command error contains
      """
      session subscription 'ghost_events' does not exist
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Subscription names are local to each session
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( value STRING );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      START;
      """
    When these Plexus commands are executed on the active session
      """
      CREATE SUBSCRIPTION events_view TO events;
      """
    Then the last command output contains
      """
      created subscription 'events_view' in domain '{{domain}}'
      """
    When a new session executes these Plexus commands
      """
      CREATE SUBSCRIPTION events_view TO events;
      """
    Then the last command output contains
      """
      created subscription 'events_view' in domain '{{domain}}'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
