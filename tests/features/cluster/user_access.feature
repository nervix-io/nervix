@user_access
Feature: Cluster users can be suspended and re-enabled without losing passwords or labels

  @deloxide_stress
  Scenario Outline: Another login suspends and restores Sam without changing the account
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN tx_domain;
      CREATE USER sam WITH PASSWORD 'sam-password-alpha' LABELS { 'team' = 'platform', 'role' = 'oncall' };
      """
    Given user "default" keeps native sessions open on every node with password "nervix-test-password"
    And user "sam" keeps native sessions open on every node with password "sam-password-alpha"
    And user "sam" keeps a console session open on the leader with password "sam-password-alpha"
    And user "sam" keeps a native session with a full reply queue on the leader with password "sam-password-alpha"
    When user "sam" with password "sam-password-alpha" opens a held transaction on domain "tx_domain" and records its id as "sam_tx"
    When the held leader session for user "default" runs this command under reference "disable_missing" and receives "user not found"
      """
      ALTER USER missing_user DISABLE;
      """
    And the held leader session for user "sam" runs this command under reference "disable_self_exact" and receives "self target"
      """
      ALTER USER sam DISABLE;
      """
    And the held leader session for user "sam" runs this command under reference "disable_self_mixed" and receives "self target"
      """
      ALTER USER SAM DISABLE;
      """
    Then the held sessions for user "sam" remain usable
    When the held leader session for user "default" runs this command under reference "enable_noop" and receives "unchanged"
      """
      ALTER USER sam ENABLE;
      """
    Then the held sessions for user "sam" remain usable
    When the held leader session for user "default" runs this command under reference "disable_sam"
      """
      ALTER USER sam DISABLE;
      """
    Then the held sessions for user "sam" end with a session-ending notice
    And the held console for user "sam" ends because authentication was revoked
    And the native session with a full reply queue ends because authentication was revoked
    And the held sessions for user "default" remain usable
    And the user directory, description, and create declaration report user "sam" as "disabled"
    And user "sam" and missing user "missing_user" are refused alike with password "sam-password-alpha" on every node
    When the held leader session for user "default" runs this command under reference "disable_sam_noop" and receives "unchanged"
      """
      ALTER USER sam DISABLE;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE IF NOT EXISTS USER sam WITH PASSWORD 'other-password-ignored';
      """
    Then the last command output contains
      """
      already exists
      """
    And the user directory, description, and create declaration report user "sam" as "disabled"
    And user "sam" and missing user "missing_user" are refused alike with password "sam-password-alpha" on every node
    When the held leader session for user "default" runs this command under reference "label_disabled"
      """
      SET LABELS ON USER sam { 'team' = 'platform', 'role' = 'away' };
      """
    Then the user directory, description, and create declaration report user "sam" as "disabled"
    And user "sam" and missing user "missing_user" are refused alike with password "sam-password-alpha" on every node
    When the held leader session for user "default" runs this command under reference "enable_sam"
      """
      ALTER USER sam ENABLE;
      """
    Then the user directory, description, and create declaration report user "sam" as "enabled"
    And user "sam" with password "sam-password-alpha" is accepted by the HTTP and WebSocket listeners
    And user "sam" with password "sam-password-alpha" can attach and revert transaction "{{sam_tx}}" on domain "tx_domain"
    When the held leader session for user "default" runs this command under reference "disable_sam"
      """
      ALTER USER sam DISABLE;
      """
    Then the user directory, description, and create declaration report user "sam" as "enabled"
    And user "sam" with password "sam-password-alpha" is accepted by the HTTP and WebSocket listeners
    When the held leader session for user "default" runs this command under reference "disable_sam_again"
      """
      ALTER USER sam DISABLE;
      """
    And the held leader session for user "default" runs this command under reference "reset_while_disabled"
      """
      ALTER USER sam SET PASSWORD 'sam-password-bravo';
      """
    Then the user directory, description, and create declaration report user "sam" as "disabled"
    And user "sam" and missing user "missing_user" are refused alike with password "sam-password-alpha" on every node
    And user "sam" and missing user "missing_user" are refused alike with password "sam-password-bravo" on every node
    When the held leader session for user "default" runs this command under reference "enable_sam_after_reset"
      """
      ALTER USER sam ENABLE;
      """
    Then the user directory, description, and create declaration report user "sam" as "enabled"
    And user "sam" with password "sam-password-bravo" is accepted by the HTTP and WebSocket listeners
    And user "sam" and missing user "missing_user" are refused alike with password "sam-password-alpha" on every node

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @deloxide_stress
  Scenario Outline: Two administrators cannot disable each other and leave no login
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER alice WITH PASSWORD 'alice-password-1';
      CREATE USER bob WITH PASSWORD 'bob-password-123';
      """
    Given user "alice" keeps native sessions open on every node with password "alice-password-1"
    And user "bob" keeps native sessions open on every node with password "bob-password-123"
    When the held leader session for user "alice" runs this command under reference "disable_initial"
      """
      ALTER USER default DISABLE;
      """
    Then user "default" and missing user "missing_user" are refused alike with password "nervix-test-password" on every node
    When the cluster is restarted with status user "alice" and password "alice-password-1"
    Then user "default" and missing user "missing_user" are refused alike with password "nervix-test-password" on every node
    Given user "alice" keeps native sessions open on every node with password "alice-password-1"
    And user "bob" keeps native sessions open on every node with password "bob-password-123"
    When users "alice" and "bob" concurrently try to disable each other on the leader
    Then at least one of "alice" with password "alice-password-1" or "bob" with password "bob-password-123" remains enabled and can administer the cluster

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @deloxide_stress_restore
  Scenario Outline: Restoring suspended and active users enforces access safety rules
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER sam WITH PASSWORD 'sam-archived-password' LABELS { 'team' = 'archive' };
      CREATE USER other_user WITH PASSWORD 'other-archived-password';
      ALTER USER sam DISABLE;
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "cluster" from node "{{leader}}" into "user_access_cluster.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming no domain
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN app;
      """
    When the CLI backs up "domain app" from node "{{leader}}" into "user_access_domain.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "app"
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER sam WITH PASSWORD 'sam-current-password' LABELS { 'team' = 'live' };
      CREATE USER operator WITH PASSWORD 'operator-password';
      """
    Given user "sam" keeps native sessions open on every node with password "sam-current-password"
    And user "operator" keeps native sessions open on every node with password "operator-password"
    When the CLI restores "domain app --as app_copy" from "user_access_domain.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "app_copy" with 0 resource versions and 0 models
    And the held sessions for user "sam" remain usable
    And the user directory, description, and create declaration report user "sam" as "enabled"
    When user "operator" with password "operator-password" restores "user_access_cluster.nvxb" with policy "fail" and mode "dry-run" and receives "failed"
    And user "operator" with password "operator-password" restores "user_access_cluster.nvxb" with policy "fail" and mode "apply" and receives "failed"
    Then the held sessions for user "sam" remain usable
    When user "sam" with password "sam-current-password" restores "user_access_cluster.nvxb" with policy "replace" and mode "dry-run" and receives "self target"
    And user "sam" with password "sam-current-password" restores "user_access_cluster.nvxb" with policy "replace" and mode "apply" and receives "self target"
    Then the held sessions for user "sam" remain usable
    And the user directory, description, and create declaration report user "sam" as "enabled"
    When user "sam" with password "sam-current-password" restores "user_access_cluster.nvxb" with policy "skip" and mode "dry-run" and receives "completed"
    And the CLI restores "cluster --on-existing-user skip" from "user_access_cluster.nvxb" on node "{{leader}}" reporting JSON as user "sam" with password "sam-current-password"
    Then the CLI restore succeeded with users 1 created, 2 skipped and 0 replaced
    And the held sessions for user "sam" remain usable
    And the user directory, description, and create declaration report user "sam" as "enabled"
    When the CLI restores "cluster --on-existing-user replace" from "user_access_cluster.nvxb" on node "{{leader}}" reporting JSON as user "operator" with password "operator-password"
    Then the CLI restore succeeded with users 0 created, 0 skipped and 3 replaced
    And the held sessions for user "sam" end with a session-ending notice
    And the held sessions for user "operator" remain usable
    And the user directory, description, and create declaration report user "sam" as "disabled"
    And user "sam" and missing user "missing_user" are refused alike with password "sam-archived-password" on every node
    When user "default" restores "user_access_cluster.nvxb" as a replacement with password "nervix-test-password" and recovers the result after signing in again
    Then the held sessions for user "operator" remain usable

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
