@client_wire_pause_recovery
Feature: Transaction-owned domain pause recovery
  @client_wire_orphaned_pause @deloxide_stress
  Scenario Outline: A model command recovers an orphaned pause before preflight on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pause_event (key I64);
      CREATE RELAY pause_input SCHEMA pause_event UNPARAMETRIZED;
      START;
      """
    Given the next model command in domain "{{domain}}" finds an orphaned pause after admission
    When this Plexus command request with execution reference "orphaned-pause-{{test_id}}" is executed on the leader node
      """
      CREATE RELAY recovered_input SCHEMA pause_event UNPARAMETRIZED;
      """
    Then the orphaned pause in domain "{{domain}}" was delivered to the model command
    And the last command request succeeded
    When this Plexus command request with execution reference "orphaned-pause-{{test_id}}" is executed on the leader node
      """
      CREATE RELAY recovered_input SCHEMA pause_event UNPARAMETRIZED;
      """
    Then the last command request succeeded
    When these Plexus statements are executed on the leader node
      """
      CREATE RELAY after_orphan SCHEMA pause_event UNPARAMETRIZED;
      SHOW CREATE RELAY after_orphan;
      """
    Then the last command output contains
      """
      after_orphan
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire_standalone_preparation @deloxide_stress
  Scenario: A stale standalone preflight recovers the applying command across repeated leadership changes
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pause_event (key I64);
      CREATE RELAY pause_input SCHEMA pause_event UNPARAMETRIZED;
      START;
      """
    Then the current leader node is saved as placeholder "first_leader"
    And a node other than placeholder "first_leader" is saved as placeholder "second_leader"
    Given standalone preparation on node "{{first_leader}}" pauses at its lookup boundary
    And standalone preparation on node "{{first_leader}}" pauses at its preflight boundary
    And domain resume on node "{{first_leader}}" pauses at its proposal boundary
    And domain resume on node "{{second_leader}}" pauses at its proposal boundary
    When the active session begins this Plexus command request with execution reference "stale-preflight-{{test_id}}" in the background
      """
      ALTER SCHEMA pause_event ADD FIELD note STRING OPTIONAL;
      """
    Then standalone preparation on node "{{first_leader}}" reaches its lookup boundary
    When leadership is transferred from node "{{first_leader}}" to node "{{second_leader}}"
    Then node "{{second_leader}}" eventually reports leader "{{second_leader}}"
    And domain resume on node "{{second_leader}}" reaches its proposal boundary
    When leadership is transferred from node "{{second_leader}}" to node "{{first_leader}}"
    Then node "{{first_leader}}" eventually reports leader "{{first_leader}}"
    When standalone preparation on node "{{first_leader}}" leaves its lookup boundary
    Then standalone preparation on node "{{first_leader}}" reaches its preflight boundary
    And domain resume on node "{{first_leader}}" reaches its proposal boundary
    When domain resume on node "{{first_leader}}" leaves its proposal boundary
    And domain resume on node "{{second_leader}}" leaves its proposal boundary
    And standalone preparation on node "{{first_leader}}" leaves its preflight boundary
    Then the background command request succeeds
    When this Plexus command request with execution reference "stale-preflight-{{test_id}}" is executed on the leader node
      """
      ALTER SCHEMA pause_event ADD FIELD note STRING OPTIONAL;
      """
    Then the last command request succeeded
    When these Plexus statements are executed on the leader node
      """
      CREATE RELAY after_pause SCHEMA pause_event UNPARAMETRIZED;
      SHOW CREATE SCHEMA pause_event;
      """
    Then the last command output contains
      """
      note STRING OPTIONAL
      """

  Scenario Outline: A completed schema alteration releases its domain before the next command on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pause_event (key I64);
      CREATE RELAY pause_input SCHEMA pause_event UNPARAMETRIZED;
      START;
      BEGIN;
      ALTER SCHEMA pause_event ADD FIELD note STRING OPTIONAL;
      COMMIT;
      """
    When these Plexus statements are executed on the leader node
      """
      ALTER SCHEMA pause_event ADD FIELD next_note STRING OPTIONAL;
      """
    Then the last command output contains
      """
      pause_event
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire_pause_lapsed_publication @deloxide_stress
  Scenario Outline: A model command whose publication met a lapsed leader lease releases its own pause on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pause_event (key I64);
      CREATE RELAY pause_input SCHEMA pause_event UNPARAMETRIZED;
      START;
      """
    Given the leader refuses the next model publication in domain "{{domain}}" and the pause release after it with "a lapsed leader lease"
    When these Plexus statements are executed on the leader node
      """
      CREATE RELAY lapsed_publication SCHEMA pause_event UNPARAMETRIZED;
      """
    Then the last command output contains
      """
      quiesce level: DOMAIN_PAUSE
      """
    And the refusal of the model publication in domain "{{domain}}" and of its pause release was delivered
    When these Plexus statements are executed on the leader node
      """
      CREATE RELAY after_lapsed_publication SCHEMA pause_event UNPARAMETRIZED;
      """
    Then the last command output contains
      """
      quiesce level: DOMAIN_PAUSE
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire_pause_saturated_publication
  Scenario Outline: A model command whose publication met a saturated consensus log stays applying until it releases its own pause on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pause_event (key I64);
      CREATE RELAY pause_input SCHEMA pause_event UNPARAMETRIZED;
      START;
      """
    Given the leader refuses the next model publication in domain "{{domain}}" and the pause release after it with "a saturated consensus log"
    When these Plexus statements are executed on the leader node
      """
      CREATE RELAY saturated_publication SCHEMA pause_event UNPARAMETRIZED;
      """
    Then the last command output contains
      """
      quiesce level: DOMAIN_PAUSE
      """
    And the refusal of the model publication in domain "{{domain}}" and of its pause release was delivered
    When these Plexus statements are executed on the leader node
      """
      CREATE RELAY after_saturated_publication SCHEMA pause_event UNPARAMETRIZED;
      """
    Then the last command output contains
      """
      quiesce level: DOMAIN_PAUSE
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire_pause_adopted_drain_timeout @deloxide_stress
  Scenario Outline: A model command whose adopted pause does not drain in time releases the pause and records one outcome on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pause_event (key I64);
      CREATE RELAY pause_input SCHEMA pause_event UNPARAMETRIZED;
      START;
      """
    Given the leader refuses the next model publication in domain "{{domain}}" and the pause release after it with "a lapsed leader lease"
    And the refused pause release in domain "{{domain}}" also forces the next domain drain to time out
    When this Plexus command request with execution reference "adopted-drain-{{test_id}}" is executed on the leader node
      """
      CREATE RELAY adopted_drain SCHEMA pause_event UNPARAMETRIZED;
      """
    Then the last command error contains
      """
      timed out draining domain
      """
    And the last command request has a known failed outcome
    And the refusal of the model publication in domain "{{domain}}" and of its pause release was delivered
    When this Plexus command request is executed on the leader node
      """
      SHOW TRANSACTIONS;
      """
    Then the only failed transaction id is saved as placeholder "transaction_id"
    And transaction "{{transaction_id}}" eventually has state "FAILED"
    And transaction "{{transaction_id}}" report step 1 eventually records planned quiesce "DOMAIN_PAUSE", actual quiesce "DOMAIN_PAUSE", execution "FAILED", and outcomes "REQUESTED,CONFIRMED,FAILED,RELEASED"
    When this Plexus command request with execution reference "adopted-drain-{{test_id}}" is executed on the leader node
      """
      CREATE RELAY adopted_drain SCHEMA pause_event UNPARAMETRIZED;
      """
    Then the last command error contains
      """
      timed out draining domain
      """
    And the last command request has a known failed outcome
    When this Plexus command request is executed on the leader node
      """
      SHOW TRANSACTIONS;
      """
    Then the only failed transaction id is saved as placeholder "repeated_transaction_id"
    And placeholder "repeated_transaction_id" equals placeholder "transaction_id"
    When these Plexus statements are executed on the leader node
      """
      CREATE RELAY after_adopted_drain SCHEMA pause_event UNPARAMETRIZED;
      """
    Then the last command output contains
      """
      quiesce level: DOMAIN_PAUSE
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire_pause_leadership @deloxide_stress
  Scenario: A refused pause release remains recoverable when its coordinator regains leadership
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pause_event (key I64);
      CREATE RELAY pause_input SCHEMA pause_event UNPARAMETRIZED;
      START;
      BEGIN;
      ALTER SCHEMA pause_event ADD FIELD note STRING OPTIONAL;
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When this Plexus command request is executed on the leader node
      """
      SHOW TRANSACTIONS;
      """
    Then the only open transaction id is saved as placeholder "transaction_id"
    Given domain resume on node "{{old_leader}}" pauses at its proposal boundary
    And domain resume on node "{{old_leader}}" pauses at its failure boundary
    And domain resume on node "{{new_leader}}" pauses at its proposal boundary
    When the active session begins this Plexus command request with execution reference "pause-commit-{{test_id}}" in the background
      """
      COMMIT;
      """
    Then domain resume on node "{{old_leader}}" reaches its proposal boundary
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then node "{{new_leader}}" eventually reports leader "{{new_leader}}"
    And domain resume on node "{{new_leader}}" reaches its proposal boundary
    When domain resume on node "{{old_leader}}" leaves its proposal boundary
    Then domain resume on node "{{old_leader}}" reaches its failure boundary
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    Then node "{{old_leader}}" eventually reports leader "{{old_leader}}"
    When domain resume on node "{{old_leader}}" leaves its failure boundary
    Then transaction "{{transaction_id}}" eventually has state "COMMITTED"
    And transaction "{{transaction_id}}" report step 1 eventually records planned quiesce "DOMAIN_PAUSE", actual quiesce "DOMAIN_PAUSE", execution "APPLIED", and outcomes "REQUESTED,CONFIRMED,FAILED,RELEASED"
    And the background command request succeeds
    When domain resume on node "{{new_leader}}" leaves its proposal boundary
    And this Plexus command request with execution reference "pause-commit-{{test_id}}" and transaction position 1 is replayed on the leader node
      """
      COMMIT;
      """
    Then the last command request succeeded
    When this Plexus command request with execution reference "pause-commit-{{test_id}}" and transaction position 1 is replayed on the leader node
      """
      COMMIT;
      """
    Then the last command request succeeded
    When these Plexus statements are executed on the leader node
      """
      ALTER SCHEMA pause_event ADD FIELD next_note STRING OPTIONAL;
      """
    Then the last command output contains
      """
      pause_event
      """

  Scenario: A refused pause release stays recoverable after the commit's admission first meets a lapsed leader lease
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pause_event (key I64);
      CREATE RELAY pause_input SCHEMA pause_event UNPARAMETRIZED;
      START;
      BEGIN;
      ALTER SCHEMA pause_event ADD FIELD note STRING OPTIONAL;
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When this Plexus command request is executed on the leader node
      """
      SHOW TRANSACTIONS;
      """
    Then the only open transaction id is saved as placeholder "transaction_id"
    Given the leader refuses the admission of execution reference "pause-commit-{{test_id}}" as a leader whose lease lapsed
    And domain resume on node "{{old_leader}}" pauses at its proposal boundary
    And domain resume on node "{{old_leader}}" pauses at its failure boundary
    And domain resume on node "{{new_leader}}" pauses at its proposal boundary
    When the active session begins this Plexus command request with execution reference "pause-commit-{{test_id}}" in the background
      """
      COMMIT;
      """
    Then domain resume on node "{{old_leader}}" reaches its proposal boundary
    And the leader refused the admission of execution reference "pause-commit-{{test_id}}" as a leader whose lease lapsed
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then node "{{new_leader}}" eventually reports leader "{{new_leader}}"
    And domain resume on node "{{new_leader}}" reaches its proposal boundary
    When domain resume on node "{{old_leader}}" leaves its proposal boundary
    Then domain resume on node "{{old_leader}}" reaches its failure boundary
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    Then node "{{old_leader}}" eventually reports leader "{{old_leader}}"
    When domain resume on node "{{old_leader}}" leaves its failure boundary
    Then transaction "{{transaction_id}}" eventually has state "COMMITTED"
    And transaction "{{transaction_id}}" report step 1 eventually records planned quiesce "DOMAIN_PAUSE", actual quiesce "DOMAIN_PAUSE", execution "APPLIED", and outcomes "REQUESTED,CONFIRMED,FAILED,RELEASED"
    And the background command request succeeds
    When domain resume on node "{{new_leader}}" leaves its proposal boundary
    And this Plexus command request with execution reference "pause-commit-{{test_id}}" and transaction position 1 is replayed on the leader node
      """
      COMMIT;
      """
    Then the last command request succeeded
    When these Plexus statements are executed on the leader node
      """
      ALTER SCHEMA pause_event ADD FIELD next_note STRING OPTIONAL;
      """
    Then the last command output contains
      """
      pause_event
      """
