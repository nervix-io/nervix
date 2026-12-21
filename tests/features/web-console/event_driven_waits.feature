Feature: The web console continues when the event it waits for happens
  The console's nodes announce how long it pauses before it repeats something nothing announces. These
  scenarios make those pauses far longer than their bounds, measure the time from the event each
  wait needs, and require the console to continue well inside the pause.

  # The old leader ends the console's session with a redirect that names the new leader, so nothing
  # is left to wait for: the console goes there at once, its open tab comes back there, and a command
  # goes with it.
  Scenario: The console continues at the leader a redirect names without pausing
    Given node-1 starts with web-console-retry-max-backoff = 60s
    And node-1 starts with web-console-retry-backoff = 60s
    And node-2 starts with web-console-retry-max-backoff = 60s
    And node-2 starts with web-console-retry-backoff = 60s
    And node-3 starts with web-console-retry-max-backoff = 60s
    And node-3 starts with web-console-retry-backoff = 60s
    And a 3 node nervix cluster is started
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
    And the first leader connected by the web console is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION watching TO items;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='active']" exists
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    And leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    And the current time is saved as timestamp placeholder "leadership moved"
    And selector ".prompt-row input" is filled with "CREATE SCHEMA created_after_move ( id I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then within "20s" of timestamp placeholder "leadership moved" selector ".terminal" contains "connected to leader '{{new_leader}}'"
    And within "20s" of timestamp placeholder "leadership moved" selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='active']" contains "ITEMS"
    And within "20s" of timestamp placeholder "leadership moved" selector ".terminal" contains "quiesce level: DYNAMIC; planned relocations: 0"

  # The page was opened on the node that leads next, which had sent it to the old leader. Being sent
  # back can mean that two nodes disagree about the leader, and then the console pauses first. Here a
  # leader served it in between, so it goes back at once. The old leader says that no leader is known
  # before it names the next one, and the session counts as served all the same.
  Scenario: The console goes back without pausing to the node it was opened on once that node leads
    Given node-1 starts with web-console-retry-max-backoff = 60s
    And node-1 starts with web-console-retry-backoff = 60s
    And node-2 starts with web-console-retry-max-backoff = 60s
    And node-2 starts with web-console-retry-backoff = 60s
    And node-3 starts with web-console-retry-max-backoff = 60s
    And node-3 starts with web-console-retry-backoff = 60s
    And a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "own_node"
    When the web console is opened on node "{{own_node}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".terminal" contains "connected to leader '{{old_leader}}'"
    When leadership is transferred from node "{{old_leader}}" to node "{{own_node}}"
    And the current time is saved as timestamp placeholder "leadership moved"
    Then within "20s" of timestamp placeholder "leadership moved" selector ".terminal" contains "connected to leader '{{own_node}}'"

  # The leader that serves the page is cut off from its peers, so it can decide nothing the operator
  # starts, and the others elect another leader. Once it learns that, it answers that it does not lead
  # and sends the session on: that is the event the command, the upload and the restore wait for. An
  # upload the operator cancelled meanwhile is not sent again.
  #
  # The restore's connection is lost while the cut-off leader still holds the restore. Without the
  # hold the leader can refuse it first, for a lease it cannot confirm, and leave no connection to
  # lose.
  Scenario: A command, an upload and a restore left without a leader continue at the next one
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
      CREATE SCHEMA item ( id I64 );
      CREATE RELAY items SCHEMA item UNPARAMETRIZED;
      CREATE RESOURCE waiting_bundle;
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "peer"
    When the CLI backs up "domain {{domain}}" from node "{{old_leader}}" into "waiting.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the web console is opened on node "{{old_leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".nav-item.resources" contains "waiting_bundle"
    Given node "{{old_leader}}" refuses its next resource upload start as a leader that could not confirm its lease
    When selector ".nav-item.resources:has-text('waiting_bundle')" is clicked
    And selector ".resource-dialog .file-upload-input" uploads resource directory "cancelled_upload"
    Then within "20s" 1 upload answer without a leader reached the web console
    When selector ".resource-dialog .dialog-close" is clicked
    Then selector ".resource-dialog" does not exist
    When selector ".backup-menu-button" is clicked
    And selector ".backup-tab[data-tab='restore']" is clicked
    And selector ".restore-file" is given backup archive "waiting.nvxb"
    And selector ".restore-domain" is filled with "{{domain}}"
    And selector ".restore-target" is filled with "{{domain}}_copy"
    And selector ".restore-dry-run" is clicked
    Then selector ".restore-status" contains "dry run planned"
    When consensus connectivity for node "{{old_leader}}" is blocked
    Then node "{{peer}}" eventually reports a leader other than "{{old_leader}}"
    Given command reference lookup on node "{{old_leader}}" pauses before proposal
    When selector ".restore-submit" is clicked
    Then the web console restore's reference lookup is held on node "{{old_leader}}" before admission
    When the web console loses its restore connection
    And the command reference lookup pause on node "{{old_leader}}" is released
    And selector ".nav-item.resources:has-text('waiting_bundle')" is clicked by script
    And selector ".resource-dialog .file-upload-input" uploads resource directory "kept_upload"
    And selector ".prompt-row input" is filled with "CREATE SCHEMA created_after_election ( id I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    And consensus connectivity for node "{{old_leader}}" is restored
    And the current time is saved as timestamp placeholder "leadership learned"
    Then within "20s" of timestamp placeholder "leadership learned" selector ".terminal" contains "quiesce level: DYNAMIC; planned relocations: 0"
    And within "20s" of timestamp placeholder "leadership learned" selector ".resource-upload-status" contains "uploaded resource version 1"
    And within "20s" of timestamp placeholder "leadership learned" selector ".restore-status" contains "restored"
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

  # The node cannot open the tab's subscription yet and says that it will announce when it can. That
  # announcement is the event the tab waits for.
  Scenario Outline: A refused tab comes back when the server announces that it can be opened on <cluster_size> nodes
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
    When the next web console session requests are held
    And the web console loses its session connection
    Then the replacement web console session requests are held
    When the held restoration is refused until the server announces that it can be opened
    Then selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='interrupted']" exists
    And selector ".terminal" contains "restoration refused (Unavailable)"
    When the server announces to the web console that the refused restoration can be opened
    And the current time is saved as timestamp placeholder "announced"
    Then within "10s" of timestamp placeholder "announced" selector ".subscription-tab[data-subscription-name='watching'][data-subscription-state='active']" contains "ITEMS"
    And selector ".terminal" contains "restoring once the server announces that it can be opened"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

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
