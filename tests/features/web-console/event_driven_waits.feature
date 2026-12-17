Feature: The web console continues when the event it waits for happens
  The console's nodes announce how long it pauses before it repeats something nothing announces. These
  scenarios make those pauses far longer than their bounds, measure the time from the event each
  wait needs, and require the console to continue well inside the pause.

  # The old leader ends the console's session with a redirect that names the new leader, so nothing
  # is left to wait for: the console goes there at once, and a command it holds goes with it.
  Scenario: The console continues at the leader a redirect names without pausing
    Given node-1 starts with web-console-retry-max-backoff = 60s
    And node-1 starts with web-console-retry-backoff = 60s
    And node-2 starts with web-console-retry-max-backoff = 60s
    And node-2 starts with web-console-retry-backoff = 60s
    And node-3 starts with web-console-retry-max-backoff = 60s
    And node-3 starts with web-console-retry-backoff = 60s
    And a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And the first leader connected by the web console is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    And the current time is saved as timestamp placeholder "leadership moved"
    And selector ".prompt-row input" is filled with "CREATE DOMAIN created_after_move;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then within "20s" of timestamp placeholder "leadership moved" selector ".terminal" contains "connected to leader '{{new_leader}}'"
    And within "20s" of timestamp placeholder "leadership moved" selector ".terminal" contains "created domain 'created_after_move'"

  # The page's node is cut off from the cluster's consensus and knows no leader, so the console stays
  # connected to it and holds what needs one. Learning who leads is the event both waits need,
  # whichever node that is.
  Scenario: A command and a restore left waiting on a node without a leader continue once it knows one
    Given node-1 starts with web-console-retry-max-backoff = 60s
    And node-1 starts with web-console-retry-backoff = 60s
    And node-1 starts with web-console-restoration-backoff = 60s
    And node-2 starts with web-console-retry-max-backoff = 60s
    And node-2 starts with web-console-retry-backoff = 60s
    And node-2 starts with web-console-restoration-backoff = 60s
    And node-3 starts with web-console-retry-max-backoff = 60s
    And node-3 starts with web-console-retry-backoff = 60s
    And node-3 starts with web-console-restoration-backoff = 60s
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA item ( id I64 );
      CREATE RELAY items SCHEMA item UNPARAMETRIZED;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "cut_off"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "waiting.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When consensus connectivity for node "{{cut_off}}" is blocked
    Then node "{{cut_off}}" eventually reports status containing "raft.current_leader: (none)"
    When the web console is opened on node "{{cut_off}}"
    Then selector ".terminal" contains "topology: not-a-leader"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN created_after_election;"
    And selector ".prompt-row input" is pressed with "Enter"
    And selector ".backup-menu-button" is clicked
    And selector ".backup-tab[data-tab='restore']" is clicked
    And selector ".restore-file" is given backup archive "waiting.nvxb"
    And selector ".restore-domain" is filled with "{{domain}}"
    And selector ".restore-target" is filled with "{{domain}}_copy"
    And selector ".restore-dry-run" is clicked
    Then selector ".restore-progress-text" reports backup archive "waiting.nvxb" sent in full
    When consensus connectivity for node "{{cut_off}}" is restored
    Then node "{{cut_off}}" eventually observes a stable leader
    When the current time is saved as timestamp placeholder "leader known"
    Then within "30s" of timestamp placeholder "leader known" selector ".terminal" contains "created domain 'created_after_election'"
    And within "30s" of timestamp placeholder "leader known" selector ".restore-status" contains "dry run planned"

  # The leader answers both uploads that it could not act as the leader, which the console cannot tell
  # from a lease it has yet to confirm. The operator cancels the first one; the second goes on at the
  # leader the session names next, and the cancelled one does not.
  Scenario: An upload its leader refused continues at the next leader and a cancelled one does not
    Given node-1 starts with web-console-retry-max-backoff = 60s
    And node-1 starts with web-console-retry-backoff = 60s
    And node-2 starts with web-console-retry-max-backoff = 60s
    And node-2 starts with web-console-retry-backoff = 60s
    And node-3 starts with web-console-retry-max-backoff = 60s
    And node-3 starts with web-console-retry-backoff = 60s
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "cancelled_upload" containing
      """
      {
        "cancelled.txt": "cancelled"
      }
      """
    And node "node-1" has resource directory "kept_upload" containing
      """
      {
        "kept.txt": "kept"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE waiting_bundle;
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When the web console is opened on node "{{old_leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".nav-item.resources" contains "waiting_bundle"
    Given node "{{old_leader}}" refuses its next resource upload start as a leader that could not confirm its lease
    When selector ".nav-item.resources:has-text('waiting_bundle')" is clicked
    And selector ".resource-dialog .file-upload-input" uploads resource directory "cancelled_upload"
    Then within "20s" node "{{old_leader}}" has refused its resource upload start
    When selector ".resource-dialog .dialog-close" is clicked
    Then selector ".resource-dialog" does not exist
    Given node "{{old_leader}}" refuses its next resource upload start as a leader that could not confirm its lease
    When selector ".nav-item.resources:has-text('waiting_bundle')" is clicked
    And selector ".resource-dialog .file-upload-input" uploads resource directory "kept_upload"
    Then within "20s" node "{{old_leader}}" has refused its resource upload start
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    And the current time is saved as timestamp placeholder "leadership moved"
    Then within "20s" of timestamp placeholder "leadership moved" selector ".resource-upload-status" contains "uploaded resource version 1"
    And selector ".resource-version-row[data-version='1'] .resource-file-list" contains "kept.txt"
    And selector ".resource-version-row[data-version='2']" does not exist

  # Nothing announces that a lost connection works again, so the download pauses before it asks for the
  # archive again. The leader the session names meanwhile is news the download goes on with.
  Scenario: A download whose connection was lost continues when the session names a leader
    Given node-1 starts with web-console-retry-max-backoff = 60s
    And node-1 starts with web-console-restoration-backoff = 60s
    And node-2 starts with web-console-retry-max-backoff = 60s
    And node-2 starts with web-console-restoration-backoff = 60s
    And node-3 starts with web-console-retry-max-backoff = 60s
    And node-3 starts with web-console-restoration-backoff = 60s
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA item ( id I64 );
      CREATE RELAY items SCHEMA item UNPARAMETRIZED;
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    Given backup archive downloads on every node pause before the archive streams
    When the web console is opened on node "{{old_leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    Given the web console's next download is expected as backup archive "continued.nvxb"
    When selector ".backup-menu-button" is clicked
    And selector ".backup-destination" is filled with "continued.nvxb"
    Then selector ".backup-preview" contains "BACKUP DOMAIN {{domain}} TO 'continued.nvxb';"
    When selector ".backup-submit" is clicked
    Then the backup archive download pause on the node that serves the download is reached
    When the web console loses its archive download connection
    And leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    And the current time is saved as timestamp placeholder "leadership moved"
    Then within "20s" of timestamp placeholder "leadership moved" selector ".backup-status" contains "downloaded 'continued.nvxb'"
    And the web console's expected download is saved
    And backup archive "continued.nvxb" has the size and digest selector ".backup-status" shows
    When the backup archive download pause is released on every node

  # The node that serves the page restarts alone. It cannot catch up with the committed state without a
  # second node, so it refuses to open the tab's subscription again and announces when it can.
  Scenario: A tab its node refused until it caught up comes back when the node announces it
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA item ( id I64 );
      CREATE RELAY items SCHEMA item UNPARAMETRIZED;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "first_peer"
    And a node other than placeholders "leader" and "first_peer" is saved as placeholder "second_peer"
    When the web console is opened on node "{{leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION watching TO items;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='active']" exists
    When node "{{first_peer}}" is stopped
    And node "{{second_peer}}" is stopped
    And node "{{leader}}" is stopped
    Given {{leader}} starts with web-console-retry-max-backoff = 60s
    And {{leader}} starts with web-console-restoration-backoff = 60s
    When node "{{leader}}" is started until public observation is available
    And selector ".subscription-tab[data-subscription-name='watching'] .tab-main" is clicked
    Then selector ".terminal" contains "restoration refused (Unavailable)"
    When node "{{first_peer}}" is started until public observation is available
    Then node "{{first_peer}}" eventually observes a stable leader
    When the current time is saved as timestamp placeholder "quorum restored"
    Then within "30s" of timestamp placeholder "quorum restored" selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='active']" contains "ITEMS"

  # The first restoration is refused for a cause nothing announces, so the tab takes one pause. The
  # transaction the console attached again holds the tab back after that, and ending the transaction
  # is the moment it can come back.
  Scenario Outline: A tab held back by the console's transaction comes back when the transaction ends on <cluster_size> nodes
    Given node-1 starts with web-console-retry-max-backoff = 20s
    And node-1 starts with web-console-restoration-backoff = 20s
    And node-2 starts with web-console-retry-max-backoff = 20s
    And node-2 starts with web-console-restoration-backoff = 20s
    And node-3 starts with web-console-retry-max-backoff = 20s
    And node-3 starts with web-console-restoration-backoff = 20s
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA item ( id I64 );
      CREATE RELAY items SCHEMA item UNPARAMETRIZED;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION watching TO items;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='active']" exists
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    And selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains " tx]>"
    When every node refuses the next subscription it is asked to open as unavailable
    And the web console loses its session connection
    Then selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='interrupted']" exists
    When selector ".subscription-tab[data-subscription-name='watching'] .tab-main" is clicked
    Then selector ".terminal" contains "restoration refused (Unavailable)"
    When the current time is saved as timestamp placeholder "restoration refused"
    Given at least "21s" have passed since timestamp placeholder "restoration refused"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    And selector ".prompt-row input" is filled with "REVERT;"
    And selector ".prompt-row input" is pressed with "Enter"
    And the current time is saved as timestamp placeholder "transaction ended"
    Then within "10s" of timestamp placeholder "transaction ended" selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='active']" contains "ITEMS"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The page shows its sign-in form after the node refused the credentials its session had. The
  # operator's new sign-in is the event the session waits for.
  Scenario Outline: Signing in again connects the console without pausing on <cluster_size> nodes
    Given node-1 starts with web-console-retry-max-backoff = 20s
    And node-1 starts with web-console-retry-backoff = 20s
    And node-2 starts with web-console-retry-max-backoff = 20s
    And node-2 starts with web-console-retry-backoff = 20s
    And node-3 starts with web-console-retry-max-backoff = 20s
    And node-3 starts with web-console-retry-backoff = 20s
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE USER former_operator WITH PASSWORD 'former-password';
      """
    And the web console is opened as user "former_operator" with password "former-password"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When the credentials the web console was opened with stop being accepted
    And the web console loses its session connection
    Then selector ".auth-error" contains "Authentication failed"
    When selector ".auth-password" is filled with "nervix-test-password"
    And selector ".auth-submit" is clicked
    And the current time is saved as timestamp placeholder "signed in"
    Then within "10s" of timestamp placeholder "signed in" selector ".topbar-status .pill.ok" contains "CONNECTED"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The clock and the feed's label are redrawn on their intervals, because time itself changes what
  # they show. A page whose tabs, commands and transfers wait for nothing looks at nothing else again.
  Scenario Outline: A connected page that waits for nothing arms no timer on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA item ( id I64 );
      CREATE RELAY items SCHEMA item UNPARAMETRIZED;
      START;
      """
    And the web console is opened on the leader node with its timers counted
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION watching TO items;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='active']" exists
    And the web console arms no timer of its own for "5s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
