@password_credentials @deloxide_stress_restore
Feature: Bounded password credentials

  Scenario Outline: A committed password policy creates credentials that survive restart and restore
    Given a <cluster_size> node nervix cluster is started
    Then user "default" with password "nervix-test-password" is accepted by the HTTP and WebSocket listeners
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER CLUSTER SET USER_PASSWORD_PBKDF2_ITERATIONS = 210000;
      CREATE USER credential_user WITH PASSWORD 'created-password';
      """
    Then the last command output contains
      """
      created user 'credential_user'
      """
    When the client connects to the leader node as user "credential_user" with password "created-password"
    Then the last command output contains
      """
      raft.current_leader:
      """
    And user "credential_user" with password "created-password" is accepted by the HTTP and WebSocket listeners
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "cluster" from node "{{leader}}" into "credentials.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming no domain
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    When the CLI restores "cluster --on-existing-user skip" from "credentials.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded with users 1 created, 1 skipped and 0 replaced
    When the client connects to the leader node as user "credential_user" with password "created-password"
    Then the last command output contains
      """
      raft.current_leader:
      """
    And user "credential_user" with password "created-password" is accepted by the HTTP and WebSocket listeners
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER CLUSTER SET USER_PASSWORD_PBKDF2_ITERATIONS = 210001;
      ALTER CLUSTER SET USER_PASSWORD_PBKDF2_ITERATIONS = 1000;
      CREATE USER changed_policy_user WITH PASSWORD 'fifteen-chars-x';
      CREATE USER long_password_user WITH PASSWORD 'test-password-0123456789-0123456789-0123456789-0123456789-0123456789-0123456789';
      """
    When the client connects to the leader node as user "changed_policy_user" with password "fifteen-chars-x"
    Then the last command output contains
      """
      raft.current_leader:
      """
    When the client connects to the leader node as user "long_password_user" with password "test-password-0123456789-0123456789-0123456789-0123456789-0123456789-0123456789"
    Then the last command output contains
      """
      raft.current_leader:
      """
    When the client connects to the leader node as user "credential_user" with password "created-password"
    Then the last command output contains
      """
      raft.current_leader:
      """
    And user "credential_user" and missing user "missing_user" are refused alike with password "wrong-sign-in-password" on every node
    When the cluster is restarted
    And the client connects to the leader node as user "credential_user" with password "created-password"
    Then the last command output contains
      """
      raft.current_leader:
      """
    And user "credential_user" with password "created-password" is accepted by the HTTP and WebSocket listeners
    And user "changed_policy_user" and missing user "missing_user" are refused alike with password "wrong-sign-in-password" on every node
    When the web console is opened as user "credential_user" with password "created-password"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
