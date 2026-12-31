@user_deletion
Feature: Cluster users can be deleted permanently and reused names stay separate from former owners

  @deloxide_stress
  Scenario Outline: Deleting the initial user survives a restart with the bootstrap secret still set
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER alice WITH PASSWORD 'alice-password-1';
      CREATE USER bob WITH PASSWORD 'bob-password-123';
      """
    Given user "default" keeps native sessions open on every node with password "nervix-test-password"
    And user "alice" keeps native sessions open on every node with password "alice-password-1"
    And user "bob" keeps native sessions open on every node with password "bob-password-123"
    When the held leader session for user "alice" runs this command under reference "delete_missing" and receives "user not found"
      """
      DELETE USER missing_user;
      """
    And the held leader session for user "alice" runs this command under reference "delete_self_exact" and receives "self target"
      """
      DELETE USER alice;
      """
    And the held leader session for user "alice" runs this command under reference "delete_self_mixed" and receives "self target"
      """
      DELETE USER ALICE;
      """
    Then the held sessions for user "alice" remain usable
    When the held leader session for user "alice" runs this command under reference "delete_initial"
      """
      DELETE USER default;
      """
    Then the held sessions for user "default" end with a session-ending notice
    And the held sessions for user "alice" remain usable
    And user "default" and missing user "missing_user" are refused alike with password "nervix-test-password" on every node
    And user "alice" with password "alice-password-1" sees user "default" absent from the directory
    And a fresh cluster backup as user "alice" with password "alice-password-1" lists exactly users "alice,bob"
    When the cluster is restarted with status user "alice" and password "alice-password-1"
    Then user "default" and missing user "missing_user" are refused alike with password "nervix-test-password" on every node
    And user "alice" with password "alice-password-1" sees user "default" absent from the directory
    Given user "alice" keeps native sessions open on every node with password "alice-password-1"
    When the held leader session for user "alice" loses the reply to this command under reference "delete_bob_lost_reply"
      """
      DELETE USER bob;
      """
    Given user "alice" keeps native sessions open on every node with password "alice-password-1"
    When the held leader session for user "alice" recovers this command under reference "delete_bob_lost_reply"
      """
      DELETE USER bob;
      """
    Then user "alice" with password "alice-password-1" sees user "bob" absent from the directory
    When the held leader session for user "alice" runs this command under reference "create_disabled_carol"
      """
      CREATE USER carol WITH PASSWORD 'carol-password-123';
      """
    And the held leader session for user "alice" runs this command under reference "disable_carol"
      """
      ALTER USER carol DISABLE;
      """
    And the held leader session for user "alice" runs this command under reference "delete_disabled_carol"
      """
      DELETE USER carol;
      """
    Then user "alice" with password "alice-password-1" sees user "carol" absent from the directory
    When the held leader session for user "alice" runs this command under reference "recreate_bob"
      """
      CREATE USER bob WITH PASSWORD 'bob-password-123';
      """
    Given user "bob" keeps native sessions open on every node with password "bob-password-123"
    When users "alice" and "bob" concurrently try to delete each other on the leader
    Then at least one of "alice" with password "alice-password-1" or "bob" with password "bob-password-123" remains enabled and can administer the cluster

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @deloxide_stress
  Scenario Outline: A new Sam cannot claim the former Sam's work
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN work_domain;
      CREATE USER sam WITH PASSWORD 'sam-shared-password' LABELS { 'team' = 'old' };
      """
    Given user "default" keeps native sessions open on every node with password "nervix-test-password"
    And user "sam" keeps native sessions open on every node with password "sam-shared-password"
    And user "sam" keeps a console session open on the leader with password "sam-shared-password"
    When user "default" with password "nervix-test-password" opens a held transaction on domain "work_domain" and records its id as "default_tx"
    And user "sam" with password "sam-shared-password" opens a held transaction on domain "work_domain" and records its id as "former_sam_tx"
    And user "sam" with password "sam-shared-password" runs a tracked command and records its reference as "former_sam_cmd"
      """
      CREATE UNPACED DOMAIN sam_owned_domain;
      """
    And user "sam" with password "sam-shared-password" backs up "domain work_domain" and records its reference as "former_sam_backup"
    And user "sam" with password "sam-shared-password" uploads resource "lookup_data" in domain "work_domain" with identity "sam-upload-1" and receives version 1
    When the held leader session for user "default" runs this command under reference "delete_former_sam"
      """
      DELETE USER sam;
      """
    Then the held sessions for user "sam" end with a session-ending notice
    And the held console for user "sam" ends because authentication was revoked
    And user "sam" and missing user "missing_user" are refused alike with password "sam-shared-password" on every node
    When the held leader session for user "default" runs this command under reference "recreate_sam"
      """
      CREATE USER SAM WITH PASSWORD 'sam-shared-password';
      """
    And the held leader session for user "default" recovers this command under reference "delete_former_sam"
      """
      DELETE USER sam;
      """
    Then the user directory, description, and create declaration report user "sam" as "enabled"
    And user "sam" has no labels in its directory description
    And user "sam" with password "sam-shared-password" is accepted by the HTTP and WebSocket listeners
    And user "default" with password "nervix-test-password" can attach and revert transaction "{{default_tx}}" on domain "work_domain"
    And user "sam" with password "sam-shared-password" cannot attach transaction "{{former_sam_tx}}" on domain "work_domain"
    And user "sam" with password "sam-shared-password" gets an owner conflict retrying reference "{{former_sam_cmd}}"
      """
      CREATE UNPACED DOMAIN sam_owned_domain;
      """
    And user "sam" with password "sam-shared-password" cannot download backup "{{former_sam_backup}}"
    And user "sam" with password "sam-shared-password" uploads resource "lookup_data" in domain "work_domain" with identity "sam-upload-1" and receives version 2

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
