Feature: Control-plane maintenance runs on events and exact deadlines
  The leader's maintenance expires an idle transaction at its deadline and resumes a command a
  previous leader left applying when it is elected, with no periodic look in between.

  Scenario Outline: An idle transaction expires at its idle timeout on <cluster_size> nodes
    Given the transaction idle timeout is configured as "2s"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then the current leader node is saved as placeholder "leader"
    Given client "owner" is connected to node "{{leader}}"
    When client "owner" executes these Plexus commands
      """
      BEGIN;
      """
    Then client "owner" transaction id is saved as placeholder "transaction_id"
    And transaction "{{transaction_id}}" reaches state "EXPIRED" within "20s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A new leader resumes a command the previous leader left applying
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    Given command finalization on node "{{old_leader}}" pauses before its outcome is recorded
    When the active session begins this Plexus command request with execution reference "resumed-{{test_id}}" in the background
      """
      CREATE RESOURCE resumed_resource;
      """
    Then the command finalization pause on node "{{old_leader}}" is reached
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then node "{{new_leader}}" eventually reports leader "{{new_leader}}"
    And node "{{new_leader}}" has no applying command execution within "20s"
    When the command finalization pause on node "{{old_leader}}" is released
    Then the background command request reports an unknown outcome because leadership moved

  Scenario Outline: Maintenance runs no pass on an idle cluster of <cluster_size> nodes, with or without an open transaction
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then the current leader node is saved as placeholder "leader"
    And node "{{leader}}" runs no maintenance pass for "5s"
    Given client "owner" is connected to node "{{leader}}"
    When client "owner" executes these Plexus commands
      """
      BEGIN;
      """
    Then client "owner" transaction id is saved as placeholder "transaction_id"
    And node "{{leader}}" runs no maintenance pass for "5s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A leader that cannot confirm its lease runs no maintenance pass until it can write again
    Given the transaction idle timeout is configured as "3s"
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then the current leader node is saved as placeholder "leader"
    Given client "owner" is connected to node "{{leader}}"
    When client "owner" executes these Plexus commands
      """
      BEGIN;
      """
    Then client "owner" transaction id is saved as placeholder "transaction_id"
    Given on three nodes, node "{{leader}}" stops receiving fresh majority confirmation
    Then node "{{leader}}" runs no maintenance pass for "5s"
    And transaction "{{transaction_id}}" eventually has state "OPEN"
    When on three nodes, majority replies to node "{{leader}}" resume in the same term
    Then transaction "{{transaction_id}}" reaches state "EXPIRED" within "20s"
