@password_rotation
Feature: Password changes end the account's earlier sessions

  @deloxide_stress
  Scenario Outline: A password change signs the account out everywhere and a retry cannot undo a later change
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER rotation_user WITH PASSWORD 'rotation-password-a';
      """
    Given user "default" keeps native sessions open on every node with password "nervix-test-password"
    And user "rotation_user" keeps native sessions open on every node with password "rotation-password-a"
    And user "rotation_user" keeps a console session open on the leader with password "rotation-password-a"
    And user "rotation_user" keeps a native session with a full reply queue on the leader with password "rotation-password-a"
    When the held leader session for user "default" runs this command under reference "bad_profile" and receives "password too short"
      """
      ALTER USER rotation_user SET PASSWORD 'short';
      """
    And the held leader session for user "default" runs this command under reference "long_password" and receives "password too long"
      """
      ALTER USER rotation_user SET PASSWORD 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
      """
    And the held leader session for user "default" runs this command under reference "missing_target" and receives "user not found"
      """
      ALTER USER missing_user SET PASSWORD 'valid-new-password';
      """
    And the held leader session for user "default" runs this command under reference "label_edit"
      """
      SET LABELS ON USER rotation_user { 'team' = 'operations' };
      """
    Then the held sessions for user "rotation_user" remain usable
    And user "rotation_user" with password "rotation-password-a" is accepted by the HTTP and WebSocket listeners
    When the held leader session for user "rotation_user" runs this command under reference "first_rotation"
      """
      ALTER USER rotation_user SET PASSWORD 'rotation-password-b';
      """
    Then the held sessions for user "rotation_user" end with a session-ending notice
    And the held console for user "rotation_user" ends because authentication was revoked
    And the native session with a full reply queue ends because authentication was revoked
    And the held sessions for user "default" remain usable
    Given user "rotation_user" keeps native sessions open on every node with password "rotation-password-b"
    When the held leader session for user "default" runs this command under reference "later_rotation"
      """
      ALTER USER rotation_user SET PASSWORD 'rotation-password-c';
      """
    Then the held sessions for user "rotation_user" end with a session-ending notice
    Given user "rotation_user" keeps native sessions open on every node with password "rotation-password-c"
    When the held leader session for user "rotation_user" runs this command under reference "first_rotation"
      """
      ALTER USER rotation_user SET PASSWORD 'rotation-password-b';
      """
    Then the held sessions for user "rotation_user" remain usable
    When the held leader session for user "rotation_user" runs this command under reference "first_rotation" and receives "changed command"
      """
      ALTER USER rotation_user SET PASSWORD 'rotation-password-d';
      """
    Then user "rotation_user" with password "rotation-password-c" is accepted by the HTTP and WebSocket listeners
    And user "rotation_user" and missing user "missing_user" are refused alike with password "rotation-password-b" on every node
    When the held leader session for user "default" runs this command under reference "same_password"
      """
      ALTER USER rotation_user SET PASSWORD 'rotation-password-c';
      """
    Then the held sessions for user "rotation_user" end with a session-ending notice
    And the held sessions for user "default" remain usable
    Given user "rotation_user" keeps native sessions open on every node with password "rotation-password-c"
    Then the held sessions for user "rotation_user" remain usable
    When the held leader session for user "rotation_user" loses the reply to this command under reference "lost_reply"
      """
      ALTER USER rotation_user SET PASSWORD 'rotation-password-c';
      """
    Then the held sessions for user "rotation_user" end with a session-ending notice
    Given user "rotation_user" keeps native sessions open on every node with password "rotation-password-c"
    When the held leader session for user "rotation_user" recovers this command under reference "lost_reply"
      """
      ALTER USER rotation_user SET PASSWORD 'rotation-password-c';
      """
    Then the held sessions for user "rotation_user" remain usable

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @deloxide_stress_restore
  Scenario Outline: Replacing a restored password ends the matching sessions
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER restored_user WITH PASSWORD 'archived-password';
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "cluster" from node "{{leader}}" into "users.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming no domain
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER restored_user WITH PASSWORD 'current-password';
      CREATE USER unaffected_user WITH PASSWORD 'unaffected-password';
      """
    Given user "restored_user" keeps native sessions open on every node with password "current-password"
    And user "unaffected_user" keeps native sessions open on every node with password "unaffected-password"
    When the CLI restores "cluster --on-existing-user skip" from "users.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded with users 0 created, 2 skipped and 0 replaced
    And the held sessions for user "restored_user" remain usable
    When the CLI restores "cluster --on-existing-user replace" from "users.nvxb" on node "{{leader}}" reporting JSON as user "unaffected_user" with password "unaffected-password"
    Then the CLI restore succeeded with users 0 created, 0 skipped and 2 replaced
    And the held sessions for user "restored_user" end with a session-ending notice
    And the held sessions for user "unaffected_user" remain usable
    And user "restored_user" with password "archived-password" is accepted by the HTTP and WebSocket listeners
    When user "restored_user" restores "users.nvxb" as a replacement with password "archived-password" and recovers the result after signing in again
    Then the held sessions for user "unaffected_user" remain usable
    When the CLI restores "cluster --on-existing-user replace" from "users.nvxb" on node "{{leader}}" reporting JSON as user "restored_user" with password "archived-password"
    Then the CLI reports an uncertain restore and saves the execution reference as "restore_reference"
    When the CLI restores "cluster --on-existing-user replace --execution-reference {{restore_reference}}" from "users.nvxb" on node "{{leader}}" reporting JSON as user "restored_user" with password "archived-password"
    Then the CLI restore succeeded with users 0 created, 0 skipped and 2 replaced
    And the CLI restore report uses execution reference "{{restore_reference}}"
    And the held sessions for user "unaffected_user" remain usable

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
