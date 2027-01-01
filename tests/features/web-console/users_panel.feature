@web_console_users
Feature: Web console Users panel
  Operators manage cluster accounts from a cluster-level Users panel backed exclusively by Plexus
  commands and typed outcomes, keeping the command editor available and preserving secret privacy
  and session isolation across independent tabs.

  Scenario Outline: Two operators manage logins in the Users panel and see the same results in Plexus
    Given a <cluster_size> node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"

    # Operator A opens Users before any domain exists, using keyboard navigation.
    When web console tab "operator_a" is opened on the leader node as user "default" with password "nervix-test-password"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".domain-select" contains "no domain"
    When selector "#users-panel-button" is pressed with "Enter"
    Then selector ".users-panel" exists
    And selector ".users-current-user" contains "default"
    And selector ".users-row[data-user='default'][data-status='enabled']" contains "You"
    And selector ".users-detail-name" contains "default"
    And selector ".users-detail-status" contains "Enabled"
    And selector ".users-create-template" contains "CREATE USER default WITH PASSWORD <password_marker>"
    And selector ".users-action-disable:disabled" exists
    And selector ".users-action-delete:disabled" exists
    And selector ".users-self-protection-note" contains "cannot disable or delete your own active login"

    # Create alice from the integrated Create user dialog (masked password, cleared on completion).
    When selector ".users-create-button" is clicked
    Then selector ".create-dialog" contains "Create user"
    When selector ".create-name" is filled with "alice"
    And selector ".create-password" is filled with "alice-initial-secret-901"
    And selector ".create-label-add" is clicked
    And selector ".create-label-row[data-row='0'] .create-label-key" is filled with "team"
    And selector ".create-label-row[data-row='0'] .create-label-value" is filled with "Operations"
    Then selector ".create-preview" contains "CREATE USER alice WITH PASSWORD '********'"
    And selector ".create-preview" does not contain "alice-initial-secret-901"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    And selector ".create-password" has value ""
    When selector ".create-close" is clicked
    Then selector ".users-row[data-user='alice'][data-status='enabled']" exists
    And the web console keeps secret marker "alice-initial-secret-901" private across terminal, recall, and storage

    # Command editor stays available beside Users panel and auto-refreshes it.
    When the web console REPL submits "CREATE USER bob WITH PASSWORD 'bob-initial-secret-902';"
    Then selector ".terminal" contains "created user 'bob'"
    And selector ".users-row[data-user='bob'][data-status='enabled']" exists
    And the web console keeps secret marker "bob-initial-secret-902" private across terminal, recall, and storage
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER carol WITH PASSWORD 'carol-initial-secret-903';
      CREATE USER dave WITH PASSWORD 'dave-initial-secret-904';
      """
    When selector ".users-refresh-button" is clicked
    Then selector ".users-row[data-user='carol'][data-status='enabled']" exists
    And selector ".users-row[data-user='dave'][data-status='enabled']" exists

    # Bounded paging with page size 2.
    When selector ".users-page-size" is set to option "2"
    Then selector ".users-row" has at most 2 elements
    And selector ".users-row[data-user='alice']" exists
    And selector ".users-row[data-user='bob']" exists
    And selector ".users-row[data-user='carol']" does not exist
    When selector ".users-page-next" is clicked
    Then selector ".users-row" has at most 2 elements
    And selector ".users-row[data-user='carol']" exists
    And selector ".users-row[data-user='dave']" exists
    When selector ".users-page-next" is clicked
    Then selector ".users-row[data-user='default']" exists
    When selector ".users-page-prev" is clicked
    Then selector ".users-row[data-user='carol']" exists
    When selector ".users-page-first" is clicked
    Then selector ".users-row[data-user='alice']" exists
    When selector ".users-page-size" is set to option "25"
    Then selector ".users-row[data-user='default']" exists

    # Inspect alice and edit labels through the integrated label editor; verify in Plexus.
    When selector ".users-row[data-user='alice']" is clicked
    Then selector ".users-detail-name" contains "alice"
    And selector ".users-detail-labels" contains "team"
    And selector ".users-detail-labels" contains "Operations"
    And selector ".users-create-template" contains "CREATE USER alice WITH PASSWORD <password_marker>"
    When selector ".users-edit-labels-button" is clicked
    Then selector ".create-dialog" contains "Edit labels"
    And selector ".labels-owner" contains "USER alice"
    When selector ".labels-entry[data-key='team'] .labels-entry-value" is filled with "Platform"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".users-detail-labels" contains "Platform"
    When this Plexus command is sent without a domain to a follower or the only node
      """
      DESCRIBE USER alice FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "description"
      /name = "alice"
      /status = "enabled"
      /labels/team = "Platform"
      """

    # Open independent tabs for Operator B (alice, interactive sign-in without ?auth=) and Operator C (bob).
    When web console tab "operator_b" is opened on the leader node without credentials
    And selector ".auth-username" is filled with "alice"
    And selector ".auth-password" is filled with "alice-initial-secret-901"
    And selector ".auth-submit" is clicked
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector "#users-panel-button" is clicked
    Then selector ".users-current-user" contains "alice"
    And selector ".users-row[data-user='alice']" contains "You"

    When web console tab "operator_c" is opened on the leader node as user "bob" with password "bob-initial-secret-902"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector "#users-panel-button" is clicked
    Then selector ".users-current-user" contains "bob"

    # Operator A tests cancellation and dismissal secret cleanup, then changes alice's password.
    When web console tab "operator_a" is selected
    And selector ".users-row[data-user='alice']" is clicked
    And selector ".users-action-password" is clicked
    Then selector ".users-action-panel" contains "alice"
    And selector ".users-action-impact" contains "end all open sessions"
    When selector ".users-password-input" is filled with "alice-cancelled-secret-905"
    Then selector ".users-action-preview" contains "ALTER USER alice SET PASSWORD '********';"
    And selector ".users-action-preview" does not contain "alice-cancelled-secret-905"
    And a sanitized screenshot of ".users-panel" is saved to "users-panel-password-preview-<cluster_size>.png"
    When selector ".users-action-cancel" is clicked
    Then selector ".users-action-panel" does not exist
    And the active tab keeps secret marker "alice-cancelled-secret-905" out of page text, URL, and storage

    When selector ".users-action-password" is clicked
    And selector ".users-password-input" is filled with "alice-rotated-secret-906"
    And selector ".users-action-confirm" is clicked
    Then selector ".users-action-feedback" contains "changed the password for user 'alice'"
    And the web console keeps secret marker "alice-rotated-secret-906" private across terminal, recall, and storage
    And the active tab keeps secret marker "alice-rotated-secret-906" out of page text, URL, and storage

    # Operator B (alice) returns to sign-in; Operator C (bob) stays connected and usable.
    When web console tab "operator_b" is selected
    Then selector ".auth-error" contains "Authentication has ended"
    And selector ".users-panel" does not exist
    When web console tab "operator_c" is selected
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".users-refresh-button" is clicked
    Then selector ".users-current-user" contains "bob"

    # Operator B signs back in with alice's new password.
    When web console tab "operator_b" is selected
    And selector ".auth-username" is filled with "alice"
    And selector ".auth-password" is filled with "alice-rotated-secret-906"
    And selector ".auth-submit" is clicked
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector "#users-panel-button" is clicked
    Then selector ".users-current-user" contains "alice"

    # Operator A tests cancellation on disable, then suspends alice (temporary suspension) and re-enables.
    When web console tab "operator_a" is selected
    And selector ".users-row[data-user='alice']" is clicked
    And selector ".users-action-disable" is clicked
    Then selector ".users-action-impact" contains "temporary"
    And selector ".users-action-impact" contains "end all open sessions"
    When selector ".users-action-cancel" is clicked
    Then selector ".users-row[data-user='alice'][data-status='enabled']" exists
    When selector ".users-action-disable" is clicked
    And selector ".users-action-confirm" is clicked
    Then selector ".users-row[data-user='alice'][data-status='disabled']" exists
    When this Plexus command is sent without a domain to a follower or the only node
      """
      DESCRIBE USER alice FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "description"
      /name = "alice"
      /status = "disabled"
      /labels/team = "Platform"
      """
    When web console tab "operator_b" is selected
    Then selector ".auth-error" contains "Authentication has ended"
    When web console tab "operator_c" is selected
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"

    When web console tab "operator_a" is selected
    And selector ".users-row[data-user='alice']" is clicked
    And selector ".users-action-enable" is clicked
    And selector ".users-action-confirm" is clicked
    Then selector ".users-row[data-user='alice'][data-status='enabled']" exists

    # Operator B signs in again after re-enable and checks stale target handling + reload.
    When web console tab "operator_b" is selected
    And selector ".auth-username" is filled with "alice"
    And selector ".auth-password" is filled with "alice-rotated-secret-906"
    And selector ".auth-submit" is clicked
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector "#users-panel-button" is clicked
    And selector ".users-row[data-user='dave']" is clicked
    Then selector ".users-detail-name" contains "dave"

    # Operator A permanently deletes carol and dave (contrasting permanent deletion vs temporary suspension).
    When web console tab "operator_a" is selected
    And selector ".users-row[data-user='carol']" is clicked
    And selector ".users-action-delete" is clicked
    Then selector ".users-action-impact" contains "permanent"
    And selector ".users-action-impact" contains "Disable"
    And selector ".users-action-impact" contains "end all open sessions"
    When selector ".users-action-confirm" is clicked
    Then selector ".users-action-feedback" contains "deleted user 'carol'"
    And selector ".users-row[data-user='carol']" eventually disappears
    When selector ".users-row[data-user='dave']" is clicked
    And selector ".users-action-delete" is clicked
    And selector ".users-action-confirm" is clicked
    Then selector ".users-action-feedback" contains "deleted user 'dave'"
    And selector ".users-row[data-user='dave']" eventually disappears
    When user "default" with password "nervix-test-password" runs this Plexus command on node "{{leader}}" in domain ""
      """
      DESCRIBE USER carol FORMAT JSON;
      """
    Then the last user inspection failed with refusal "user_not_found"

    # Operator B still had dave selected; acting on stale selection gives a clear result and refreshes.
    When web console tab "operator_b" is selected
    And selector ".users-action-disable" is clicked
    And selector ".users-action-confirm" is clicked
    Then selector ".users-action-feedback" contains "does not exist"
    And selector ".users-row[data-user='dave']" eventually disappears

    # Wide and narrow viewports keep the Users panel usable without horizontal overflow.
    When selector ".users-row[data-user='alice']" is clicked
    Then selector ".users-detail-name" contains "alice"
    When the browser viewport is resized to 1440 by 900
    Then selector ".users-panel" fits within the viewport width
    And a sanitized screenshot of "page" is saved to "users-panel-wide-<cluster_size>.png"
    When the browser viewport is resized to 480 by 800
    Then selector ".users-panel" fits within the viewport width
    And a sanitized screenshot of "page" is saved to "users-panel-narrow-<cluster_size>.png"
    When the browser viewport is resized to 1280 by 800

    # Reloading an interactively signed-in tab clears transient state and never leaks secrets.
    When the web console page is reloaded
    Then selector ".auth-panel" exists
    And the active tab keeps secret marker "alice-rotated-secret-906" out of page text, URL, and storage

    # Explicit sign-out in Operator C clears stale account views cleanly.
    When web console tab "operator_c" is selected
    And selector "#sign-out-button" is clicked
    Then selector ".auth-panel" exists
    And selector ".users-panel" does not exist

    Examples:
      | cluster_size | password_marker |
      | 1            | <redacted>      |
      | 3            | <redacted>      |

  Scenario: Users panel preserves selected domain and explains transaction write restrictions while keeping reads available
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE USER tx_peer WITH PASSWORD 'tx-peer-secret-911';
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When selector "#users-panel-button" is clicked
    Then selector ".users-panel" exists
    And selector ".domain-select" contains "{{domain}}"
    And selector ".users-tx-notice" contains "transaction"
    And selector ".users-row[data-user='tx_peer'][data-status='enabled']" exists
    When selector ".users-row[data-user='tx_peer']" is clicked
    Then selector ".users-detail-name" contains "tx_peer"
    And selector ".users-create-template" contains "CREATE USER tx_peer WITH PASSWORD <redacted>"
    And selector ".users-action-password:disabled" exists
    And selector ".users-action-disable:disabled" exists
    And selector ".users-action-delete:disabled" exists
    When selector ".users-panel-close" is clicked
    Then selector ".domain-select" contains "{{domain}}"
    And selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "REVERT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".transaction-indicator" eventually disappears
    When selector "#users-panel-button" is clicked
    Then selector ".users-tx-notice" does not exist
    And selector ".users-row[data-user='tx_peer']" exists

  Scenario: Users panel mutation survives a lost reply and leader change under one execution reference
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER failover_peer WITH PASSWORD 'failover-peer-secret-912';
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    When the web console is opened on node "{{old_leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector "#users-panel-button" is clicked
    And selector ".users-row[data-user='failover_peer']" is clicked
    And selector ".users-action-disable" is clicked
    Given command response delivery on node "{{old_leader}}" pauses after execution
    When selector ".users-action-confirm" is clicked
    Then the command response delivery pause on node "{{old_leader}}" is reached
    And selector ".users-action-reference" saves its text as placeholder "failover_ref"
    And selector ".users-action-confirm:disabled" exists
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    And the command response delivery pause on node "{{old_leader}}" is released
    Then selector ".terminal" contains "connected to leader '{{new_leader}}'"
    And selector ".users-row[data-user='failover_peer'][data-status='disabled']" exists
    And selector ".users-action-feedback" contains "disabled user 'failover_peer'"
    And selector ".terminal" contains "disabled user 'failover_peer'" exactly 1 times

  Scenario: Self-password change with a lost reply allows fresh sign-in and recovery without transferring to another login
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA item ( id I64 );
      CREATE RELAY items SCHEMA item UNPARAMETRIZED;
      CREATE USER self_rotator WITH PASSWORD 'self-rotator-old-913';
      CREATE USER other_login WITH PASSWORD 'other-login-secret-914';
      """
    And web console tab "self_tab" is opened on the leader node without credentials
    And selector ".auth-username" is filled with "self_rotator"
    And selector ".auth-password" is filled with "self-rotator-old-913"
    And selector ".auth-submit" is clicked
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION private_feed TO items;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-name='private_feed']" exists
    When selector "#users-panel-button" is clicked
    And selector ".users-row[data-user='self_rotator']" is clicked
    And selector ".users-action-password" is clicked
    And selector ".users-password-input" is filled with "self-rotator-new-915"
    Given command response delivery on every node pauses after execution
    When selector ".users-action-confirm" is clicked
    Then the command response delivery pause on the node that executes the command is reached
    When the web console loses its session connection
    And the command response delivery pause is released on every node
    Then selector ".auth-error" contains "Authentication has ended"
    And selector ".auth-recovery-reference" saves its text as placeholder "self_change_ref"
    And the active tab keeps secret marker "self-rotator-new-915" out of page text, URL, and storage
    And a sanitized screenshot of "page" is saved to "users-panel-self-change-recovery.png"

    # Signing in as a different user never restores self_rotator's subscription tab or recovers their command.
    When selector ".auth-username" is filled with "other_login"
    And selector ".auth-password" is filled with "other-login-secret-914"
    And selector ".auth-submit" is clicked
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".subscription-tab[data-subscription-name='private_feed']" does not exist
    When selector "#users-panel-button" is clicked
    And selector ".users-recover-toggle" is clicked
    And selector ".users-recover-reference" is filled with "{{self_change_ref}}"
    And selector ".users-recover-target" is filled with "self_rotator"
    And selector ".users-recover-password" is filled with "self-rotator-new-915"
    And selector ".users-recover-submit" is clicked
    Then selector ".users-recover-feedback" contains "conflicts by owner"
    And the active tab keeps secret marker "self-rotator-new-915" out of page text, URL, and storage

    # Signing out and signing back in as self_rotator with the new password recovers the original outcome.
    When selector "#sign-out-button" is clicked
    And selector ".auth-username" is filled with "self_rotator"
    And selector ".auth-password" is filled with "self-rotator-new-915"
    And selector ".auth-submit" is clicked
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".subscription-tab[data-subscription-name='private_feed']" does not exist
    When selector "#users-panel-button" is clicked
    And selector ".users-recover-toggle" is clicked
    And selector ".users-recover-reference" is filled with "{{self_change_ref}}"
    And selector ".users-recover-target" is filled with "self_rotator"
    And selector ".users-recover-password" is filled with "self-rotator-new-915"
    And selector ".users-recover-submit" is clicked
    Then selector ".users-recover-feedback" contains "changed the password for user 'self_rotator'"
    And selector ".topbar-status .pill.ok" contains "CONNECTED"
    And the active tab keeps secret marker "self-rotator-new-915" out of page text, URL, and storage
