Feature: Web console Plexus REPL
  @client_wire67
  Scenario Outline: Web console recovers an uncertain command on its existing session
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA source_event ( value I64 );
      CREATE RELAY events SCHEMA source_event UNPARAMETRIZED;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".prompt-row" contains "{{domain}}"
    And selector ".domain-clock" contains "UNPACED"
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION live_events TO events;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-state='active']" contains "EVENTS"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Given the next three successful replies to console command "CREATE SCHEMA recovered_once ( value I64 );" are uncertain
    When selector ".prompt-row input" is filled with "CREATE SCHEMA recovered_once ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then the uncertain console command kept its connection and existing attachments
    And selector ".terminal" contains "quiesce level: DYNAMIC; planned relocations: 0" exactly 1 times

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @console_foreign_execution
  Scenario Outline: Web console refuses a command outcome that names another execution and recovers its own
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".prompt-row" contains "{{domain}}"
    Given the next successful reply to console command "CREATE SCHEMA answered_once ( value I64 );" names another execution
    When selector ".prompt-row input" is filled with "CREATE SCHEMA answered_once ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then the console repeated the command under its own execution reference on a new connection
    And selector ".terminal" contains "protocol violation: the reply to command execution '{{own_execution}}' names execution '{{foreign_execution}}'"
    And selector ".terminal" contains "quiesce level: DYNAMIC; planned relocations: 0" exactly 1 times
    And selector ".terminal" does not contain "another execution's failure"

    Given the next successful reply to console command "CREATE RESOURCE answered_bundle;" names another execution
    When selector ".create-menu-button" is pressed with "Enter"
    And selector ".create-menu [data-create-kind='resource']" is pressed with "Enter"
    And selector ".create-name" is filled with "answered_bundle"
    Then selector ".create-preview" contains "CREATE RESOURCE answered_bundle;"
    When selector ".create-submit" is pressed with "Enter"
    Then the console repeated the command under its own execution reference on a new connection
    And selector ".create-status" contains "Completed"
    And selector ".terminal" contains "created resource 'answered_bundle'" exactly 1 times
    And selector ".terminal" does not contain "another execution's failure"
    And selector ".resource-dialog" contains "answered_bundle"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @connector_completion
  Scenario Outline: Web console completes connector expressions from their declared scope
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".prompt-row" contains "{{domain}}"
    When selector ".prompt-row input" is filled with "<prefix>"
    Then selector ".suggestions" contains "<function>"

    Examples:
      | cluster_size | prefix                                                                                                                                                                             | function    |
      | 1            | CREATE HTTP ENDPOINT INGESTOR i FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING codec FILTER WHERE read_                                   | read_header |
      | 1            | CREATE KAFKA TOPIC EMITTER e FROM incoming WHERE co                                                                                                                                | coalesce    |
      | 1            | ALTER HTTP ENDPOINT INGESTOR i ADD ROUTE TO outgoing SET value = read_                                                                                                             | read_header |
      | 3            | CREATE HTTP ENDPOINT INGESTOR i FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING codec FILTER WHERE read_                                   | read_header |
      | 3            | CREATE KAFKA TOPIC EMITTER e FROM incoming WHERE co                                                                                                                                | coalesce    |
      | 3            | ALTER HTTP ENDPOINT INGESTOR i ADD ROUTE TO outgoing SET value = read_                                                                                                             | read_header |
      | 1            | CREATE KAFKA TOPIC INGESTOR i FROM broker TOPIC 'events' OFFSET BY CONSUMER GROUP 'g' START AT EARLIEST MODE NO ACK ON QUIESCE SUSPEND DECODE USING codec FILTER WHERE metadata.to | topic       |
      | 1            | CREATE HTTP ENDPOINT INGESTOR i FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING codec FILTER WHERE coalesce(read_                          | read_header |
      | 3            | CREATE KAFKA TOPIC INGESTOR i FROM broker TOPIC 'events' OFFSET BY CONSUMER GROUP 'g' START AT EARLIEST MODE NO ACK ON QUIESCE SUSPEND DECODE USING codec FILTER WHERE metadata.to | topic       |
      | 3            | CREATE HTTP ENDPOINT INGESTOR i FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING codec FILTER WHERE coalesce(read_                          | read_header |

  Scenario: Web console sends simple Plexus commands and renders responses
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-error" contains "NO ACTIVE DATAFLOW GRAPH"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN {{domain}};"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE DOMAIN {{domain}};"
    And selector ".terminal" contains "created domain '{{domain}}'"
    When selector ".prompt-row input" is filled with "SHOW CLUSTER STATUS;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "SHOW CLUSTER STATUS;"
    And selector ".terminal" contains "{{domain}} status=Stopped"
    And selector ".terminal" is scrolled to bottom

  # Each branch of the window keeps the row it was sent, which is larger than the 1 KiB it asked for.
  @domain_memory
  Scenario Outline: Web console shows what a graph holds beside its memory request and its state limit
    Given a repeated text placeholder "filler" of 16384 bytes is prepared
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, body STRING );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, body string );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA orders;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY recent SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE VHOST edge console-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR latest FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES
        MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        MEMORY REQUEST 1KiB
        TO recent SET tenant = FIRST(input.tenant), body = FIRST(input.body);
      START;
      """
    And http payload is posted to node "node-1" with host "console-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","body":"{{filler}}"}
      """
    And http payload is posted to node "node-1" with host "console-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","body":"{{filler}}"}
      """
    Then within "30s" DESCRIBE DOMAIN on node "node-1" contains
      """
      window state: the fullest of 2 copies takes
      """
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".prompt-row" contains "{{domain}}"
    When selector ".prompt-row input" is filled with "DESCRIBE DOMAIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "window processor latest: holds"
    And selector ".terminal" contains "; planned 2KiB"
    And selector ".terminal" contains "window state: the fullest of 2 copies takes"
    And selector ".terminal" contains "of MAX STATE SIZE 1MiB"
    And selector ".terminal" contains "server node-1: all domains hold"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Web console lets the server decide which commands need a selected domain
    Given a <cluster_size> node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "SHOW CLUSTER STATUS;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "[schedule]"
    When selector ".prompt-row input" is filled with "CREATE SCHEMA unselected_schema ( id I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "no active domain selected"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire13
  Scenario: Web console bounds REPL history while commands remain responsive
    Given a 1 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When the web console submits "LIST DOMAINS;" 150 times
    And selector ".prompt-row input" is filled with "SHOW CLUSTER STATUS;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "SHOW CLUSTER STATUS;"
    And selector ".terminal .term-line" has at most 256 elements

  @client_wire24
  Scenario: Web console refuses a command past its outstanding requests and recovers once they complete
    Given a 1 node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"
    When the web console is opened on the leader node with its request window observed
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    Given command response delivery on node "{{leader}}" pauses after execution
    When selector ".prompt-row input" is filled with "CREATE SCHEMA unselected_schema ( id I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then the command response delivery pause on node "{{leader}}" is reached
    When the web console submits "CREATE SCHEMA unselected_schema ( id I64 );" 256 times
    Then selector ".terminal" contains "256 requests are already outstanding in the console's session; this one was not sent"
    When the command response delivery pause on node "{{leader}}" is released
    Then selector ".terminal" contains "no active domain selected"
    # The outstanding limit includes lookups. After these replies, the remaining
    # one-line results cannot fill the retained history and erase the follow-up.
    And the web console has received replies to at least 128 observed commands
    When selector ".prompt-row input" is filled with "DESCRIBE CLUSTER;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "cluster uid:"

  @client_wire36
  Scenario: Web console completes its latest input after a full command request window drains
    Given a 1 node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"
    When the web console is opened on the leader node with its request window observed
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    Given command response delivery on node "{{leader}}" pauses after execution
    When selector ".prompt-row input" is filled with "SHOW CLUSTER STATUS;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then the command response delivery pause on node "{{leader}}" is reached
    When the web console submits "SHOW CLUSTER STATUS;" 63 times
    Then the web console has sent 64 observed commands
    When selector ".prompt-row input" is filled with "CREATE "
    And the web console finishes its scheduled input callbacks
    Then the observed web console session stays within its request window
    When the command response delivery pause on node "{{leader}}" is released
    Then selector ".suggestions" contains "DOMAIN"
    And the observed web console session stays within its request window

  @client_wire13
  Scenario: Web console preserves several pending commands across a leader change
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    Given command response delivery on node "{{old_leader}}" pauses after execution
    When the web console is opened on node "{{old_leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE SCHEMA pending_one ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then the command response delivery pause on node "{{old_leader}}" is reached
    When selector ".prompt-row input" is filled with "CREATE SCHEMA pending_two ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    And selector ".prompt-row input" is filled with "CREATE SCHEMA pending_three ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    And leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    And the command response delivery pause on node "{{old_leader}}" is released
    Then selector ".terminal" contains "connected to leader '{{new_leader}}'"
    When selector ".prompt-row input" is filled with "SHOW CREATE SCHEMA pending_two;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains
      """
      CREATE SCHEMA pending_two (
        value I64
      );
      """
    When selector ".prompt-row input" is filled with "SHOW CREATE SCHEMA pending_three;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains
      """
      CREATE SCHEMA pending_three (
        value I64
      );
      """

  @repl_prompt_viewport
  Scenario: Web console keeps the REPL command row visible in a short viewport
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    And the browser viewport is resized to 1534 by 704
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".prompt-row" is pinned to viewport bottom

  Scenario: Web console submits the edited input value and renders repeated responses
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN stale_repl_value;"
    And selector ".prompt-row input" is pressed with "Control+A"
    And selector ".prompt-row input" is pressed with "Backspace"
    Then selector ".prompt-row input" has value ""
    When selector ".prompt-row input" is typed with "CREATE DOMAIN {{domain}};"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE DOMAIN {{domain}};"
    And selector ".terminal" contains "created domain '{{domain}}'"
    And selector ".terminal" does not contain "stale_repl_value"
    And selector ".prompt-row input" has value ""
    When selector ".prompt-row input" is typed with "LIST DOMAINS;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "{{domain}} pace=UNPACED status=STOPPED"
    When selector ".prompt-row input" is typed with "LIST DOMAINS;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "LIST DOMAINS;" exactly 2 times
    And selector ".terminal" contains "{{domain}} pace=UNPACED status=STOPPED" exactly 2 times
    And selector ".terminal" is scrolled to bottom

  Scenario: Web console navigates REPL command history with arrow keys
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN {{domain}};"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "created domain '{{domain}}'"
    When selector ".prompt-row input" is filled with "SHOW CLUSTER STATUS;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "{{domain}} status=Stopped"
    When selector ".prompt-row input" is filled with "SHOW "
    And selector ".prompt-row input" is pressed with "ArrowUp"
    Then selector ".prompt-row input" has value "SHOW CLUSTER STATUS;"
    When selector ".prompt-row input" is pressed with "ArrowUp"
    Then selector ".prompt-row input" has value "CREATE DOMAIN {{domain}};"
    When selector ".prompt-row input" is pressed with "ArrowDown"
    Then selector ".prompt-row input" has value "SHOW CLUSTER STATUS;"
    When selector ".prompt-row input" is pressed with "ArrowDown"
    Then selector ".prompt-row input" has value "SHOW "

  Scenario: Web console submits explicit Plexus transactions
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN production;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "created domain 'production'"
    And selector ".prompt-row" contains "production"
    When selector ".prompt-row input" is filled with "BEGIN; CREATE HTTP CLIENT http_main CONFIG { endpoint = 'http://example.com/a;b', timeout_ms = 5000}; CREATE SCHEMA notification ( user_id I64 ); COMMIT"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "BEGIN; CREATE HTTP CLIENT http_main CONFIG { endpoint = 'http://example.com/a;b', timeout_ms = 5000}; CREATE SCHEMA notification ( user_id I64 ); COMMIT"
    And selector ".terminal" contains "quiesce level: DYNAMIC"
    When selector ".prompt-row input" is filled with "SHOW CREATE SCHEMA notification"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains
      """
      CREATE SCHEMA notification (
        user_id I64
      );
      """

  Scenario: Web console commands opened on a follower are handled by the leader
    Given a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "follower"
    When leadership is transferred from node "{{follower}}" to node "{{leader}}"
    And the web console is opened on node "{{follower}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".terminal" contains "connected to leader '{{leader}}'"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN {{domain}};"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE DOMAIN {{domain}};"
    And selector ".terminal" contains "created domain '{{domain}}'"

  Scenario: Web console transaction prompts show active transaction state
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN {{domain}};"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "created domain '{{domain}}'"
    And selector ".prompt-row" contains "{{domain}}"
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "transaction started"
    And selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "CREATE SCHEMA reverted_notification ( user_id I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC"
    And selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "REVERT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "transaction reverted: dropped 1 command(s)"
    And selector ".prompt-row" does not contain "{{domain}} tx"

  Scenario: Web console transactions opened on a follower are handled by the leader
    Given a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "follower"
    When leadership is transferred from node "{{follower}}" to node "{{leader}}"
    And the web console is opened on node "{{follower}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".terminal" contains "connected to leader '{{leader}}'"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN production;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "created domain 'production'"
    And selector ".prompt-row" contains "production"
    When selector ".prompt-row input" is filled with "BEGIN; CREATE SCHEMA follower_notification ( user_id I64 ); COMMIT"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC"
    When selector ".prompt-row input" is filled with "SHOW CREATE SCHEMA follower_notification"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains
      """
      CREATE SCHEMA follower_notification (
        user_id I64
      );
      """

  Scenario: Web console reattaches an open transaction after leader switchover
    Given a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}" through resettable endpoint "console"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN {{domain}};"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "created domain '{{domain}}'"
    And selector ".prompt-row" contains "{{domain}}"
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "CREATE SCHEMA before_switchover ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC"
    When the stallable endpoint "console" resets its connections
    Then the web console reports each acknowledged clock attachment for domain "{{domain}}" exactly once per session after at least 2 sessions
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then node "{{old_leader}}" eventually reports leader "{{new_leader}}"
    And selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".terminal" contains "connected to leader '{{new_leader}}'"
    And selector ".prompt-row" contains "{{domain}} tx"
    And the web console reports each acknowledged clock attachment for domain "{{domain}}" exactly once per session after at least 3 sessions
    Given command response delivery on node "{{new_leader}}" pauses after execution
    When selector ".prompt-row input" is filled with "CREATE SCHEMA after_switchover ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then the command response delivery pause on node "{{new_leader}}" is reached
    When selector ".transaction-indicator" is pressed with "Enter"
    Then selector ".transaction-inspector .inspector-summary" contains "2 accepted"
    And selector ".transaction-inspector .inspector-item[data-name='before_switchover']" contains "SCHEMA"
    And selector ".transaction-inspector .inspector-item[data-name='after_switchover']" contains "SCHEMA"
    When selector ".transaction-inspector button[aria-label='Close transaction inspector']" is pressed with "Enter"
    And the command response delivery pause on node "{{new_leader}}" is released
    Then selector ".terminal" contains "quiesce level: DYNAMIC" exactly 2 times
    When selector ".prompt-row input" is filled with "COMMIT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC" exactly 3 times
    And selector ".prompt-row" does not contain "{{domain}} tx"
    When selector ".prompt-row input" is filled with "SHOW CREATE SCHEMA after_switchover;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains
      """
      CREATE SCHEMA after_switchover (
        value I64
      );
      """

  @client_wire33
  Scenario: Web console recovers a reverted command's own outcome after its reply is lost
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "CREATE SCHEMA reverted_schema ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC"
    Given command response delivery on node "{{old_leader}}" pauses after execution
    When selector ".prompt-row input" is filled with "REVERT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then the command response delivery pause on node "{{old_leader}}" is reached
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then selector ".terminal" contains "finished with outcome REVERTED"
    When the command response delivery pause on node "{{old_leader}}" is released
    Then selector ".terminal" contains "connected to leader '{{new_leader}}'"
    And selector ".terminal" contains "transaction reverted: dropped 1 command(s)" exactly 1 times

  @client_wire33
  Scenario: Web console resolves a Create command held when its transaction finishes during reconnect
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}"
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    Given command response delivery on node "{{old_leader}}" pauses after execution
    When selector ".prompt-row input" is filled with "REVERT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then the command response delivery pause on node "{{old_leader}}" is reached
    Given command admission on node "{{old_leader}}" pauses before proposal
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='resource']" is clicked
    And selector ".create-name" is filled with "unadmitted_bundle"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Submitting"
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then selector ".terminal" contains "finished with outcome REVERTED"
    When the command response delivery pause on node "{{old_leader}}" is released
    And the command admission pause on node "{{old_leader}}" is released
    Then selector ".terminal" contains "connected to leader '{{new_leader}}'"
    And selector ".create-status" contains "Failed"

  Scenario: Web console autocompletes Plexus commands
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "SH"
    Then selector ".suggestions" contains "SHOW"
    When selector ".prompt-row input" is pressed with "Tab"
    Then selector ".prompt-row input" has value "SHOW"
    When selector ".prompt-row input" is filled with "SHOW "
    Then selector ".suggestions" contains "CLUSTER"
    When selector ".prompt-row input" is pressed with "Tab"
    Then selector ".prompt-row input" has value "SHOW CLUSTER"
    When selector ".prompt-row input" is pressed with "Tab"
    Then selector ".prompt-row input" has value "SHOW CORRELATOR"
    When selector ".prompt-row input" is pressed with "Tab"
    Then selector ".prompt-row input" has value "SHOW CREATE"

  @connector_completion
  Scenario: Web console completion replaces the word at the cursor and keeps the suffix
    Given a 1 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "SHOW CLUST;"
    And selector ".prompt-row input" is pressed with "ArrowLeft"
    And selector ".prompt-row input" is pressed with "E"
    Then selector ".suggestions" contains "CLUSTER"
    When selector ".prompt-row input" is pressed with "Tab"
    Then selector ".prompt-row input" has value "SHOW CLUSTER;"

  Scenario: Web console completion preserves a Unicode suffix
    Given a 1 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "SHOW CLUST;😊"
    And selector ".prompt-row input" is pressed with "ArrowLeft"
    And selector ".prompt-row input" is pressed with "ArrowLeft"
    And selector ".prompt-row input" is pressed with "E"
    Then selector ".suggestions" contains "CLUSTER"
    When selector ".prompt-row input" is pressed with "Tab"
    Then selector ".prompt-row input" has value "SHOW CLUSTER;😊"

  Scenario: Web console reports when a semantic reference has no domain context
    Given a 1 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "DROP RELAY "
    Then selector ".completion-status" contains "Select an existing domain"

  Scenario: Web console completion follows the selected domain
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA local_only ( value I64 );
      CREATE UNPACED DOMAIN {{domain}}_other;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "DROP SCHEMA "
    Then selector ".suggestions" contains "local_only"
    When selector ".domain-select" is clicked
    And selector ".domain-menu [data-domain='{{domain}}_other']" is clicked
    Then selector ".domain-select" contains "{{domain}}_other"
    When selector ".prompt-row input" is filled with "CREATE SCHEMA remote_only ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC"
    When selector ".prompt-row input" is filled with "DROP SCHEMA "
    Then selector ".suggestions" contains "remote_only"
    And selector ".suggestions" does not contain "local_only"

  Scenario: Web console completes a field from the named schema
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event ( value I64, secret STRING );
      CREATE SCHEMA unrelated ( unrelated_field I64 );
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "ALTER SCHEMA order_event DROP FIELD val"
    Then selector ".suggestions" contains "value"
    And selector ".suggestions" does not contain "unrelated_field"

  @connector_completion
  Scenario: Web console completes functions and scoped fields inside a route expression
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( value I64, other STRING );
      CREATE SCHEMA unrelated ( other_schema_field I64 );
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE JUNCTION normalizer FROM incoming UNPARAMETRIZED TO outgoing SET value = co"
    Then selector ".suggestions" contains "coalesce"
    When selector ".prompt-row input" is filled with "CREATE JUNCTION normalizer FROM incoming UNPARAMETRIZED TO outgoing SET value = input.va"
    Then selector ".suggestions" contains "value"
    And selector ".suggestions" does not contain "other_schema_field"
    When selector ".prompt-row input" is filled with "CREATE JUNCTION normalizer FROM incoming UNPARAMETRIZED TO outgoing SET va"
    Then selector ".suggestions" contains "value"
    And selector ".suggestions" does not contain "other_schema_field"

  @window_collection_completion
  Scenario: Web console completes the collection aggregates a window route's bound admits
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( device STRING, cpu F64 );
      CREATE SCHEMA history ( cpu_values ARRAY<F64, 3> );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY histories SCHEMA history UNPARAMETRIZED;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE WINDOW PROCESSOR history FROM readings WIDTH 3 MESSAGES STEP 1 MESSAGES UNPARAMETRIZED TO histories SET cpu_values = COLLECT_"
    Then selector ".suggestions" contains "COLLECT_ARRAY"
    And selector ".suggestions" contains "COLLECT_VEC"
    When selector ".prompt-row input" is filled with "CREATE WINDOW PROCESSOR history FROM readings WIDTH 10s DURATION STEP 1s DURATION MAX STATE SIZE 1MiB UNPARAMETRIZED TO histories SET cpu_values = COLLECT_"
    Then selector ".suggestions" contains "COLLECT_VEC"
    And selector ".suggestions" does not contain "COLLECT_ARRAY"
    When selector ".prompt-row input" is filled with "CREATE WINDOW PROCESSOR history FROM readings WIDTH 3 MESSAGES STEP 1 MESSAGES UNPARAMETRIZED TO histories SET cpu_values = COLLECT_ARRAY(co"
    Then selector ".suggestions" contains "coalesce"
    And selector ".suggestions" does not contain "COLLECT_"

  @connector_completion
  Scenario: Web console offers header functions only where the transport supports headers
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING codec TO outgoing SET value = read_"
    Then selector ".suggestions" contains "read_header"
    And selector ".suggestions" contains "read_headers"
    When selector ".prompt-row input" is filled with "CREATE MQTT TOPIC INGESTOR ingestor FROM broker TOPIC 'events' SESSION PERSISTENT QOS 1 MODE NO ACK ON QUIESCE SUSPEND DECODE USING codec TO outgoing SET value = read_"
    Then selector ".suggestions" contains "read_header"
    And selector ".suggestions" contains "read_headers"
    When selector ".prompt-row input" is filled with "CREATE REDIS PUBSUB INGESTOR ingestor FROM broker CHANNEL 'events' MODE NO ACK ON QUIESCE DROP DECODE USING codec TO outgoing SET value = read_"
    Then selector ".suggestions" does not contain "read_header"
    When selector ".prompt-row input" is filled with "CREATE KAFKA TOPIC EMITTER emitter FROM incoming TO broker TOPIC 'events' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING codec INVOKE write_"
    Then selector ".suggestions" contains "write_header"
    When selector ".prompt-row input" is filled with "CREATE SENTRY EVENT EMITTER emitter FROM incoming TO client MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING codec INVOKE write_"
    Then selector ".suggestions" does not contain "write_header"

  Scenario: Web console autocompletes entities queued in an open transaction
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN {{domain}};"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "created domain '{{domain}}'"
    And selector ".prompt-row" contains "{{domain}}"
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "transaction started"
    And selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "CREATE SCHEMA queued_order ( order_id I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC"
    When selector ".prompt-row input" is filled with "CREATE RELAY queued_orders SCHEMA queued_"
    Then selector ".suggestions" contains "queued_order"
    When selector ".prompt-row input" is filled with "CREATE RELAY queued_orders SCHEMA queued_order UNPARAMETRIZED;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC" exactly 2 times
    When selector ".prompt-row input" is filled with "DROP RELAY queued_"
    Then selector ".suggestions" contains "queued_orders"
    When selector ".prompt-row input" is filled with "DROP RELAY queued_orders;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC" exactly 3 times
    When selector ".prompt-row input" is filled with "DROP RELAY queued_"
    Then selector ".suggestions" does not contain "queued_orders"

  Scenario: Web console autocompletes LATEST and completed resource versions after VERSION
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has TLS resource directory "tls_v1" for hosts "complete.example.com"
    And node "node-1" has TLS resource directory "tls_v2" for hosts "complete.example.com"
    And node "node-1" has TLS resource directory "tls_v3" for hosts "complete.example.com"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE tls_bundle;
      UPLOAD RESOURCE tls_bundle VERSION '{{tls_v1}}';
      UPLOAD RESOURCE tls_bundle VERSION '{{tls_v2}}';
      """
    Then the current leader node is saved as placeholder "upload_leader"
    Given resource installation on node "{{upload_leader}}" fails before promotion
    And client "uploader" is connected to the leader node
    When client "uploader" upload of resource "tls_bundle" from "{{tls_v3}}" with identity "failed-version" fails with "for version 3 failed"
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE VHOST edge complete.example.com WITH TLS tls_bundle VERSION "
    Then selector ".suggestions" contains "LATEST"
    And selector ".suggestions" contains "1"
    And selector ".suggestions" contains "2"
    And selector ".suggestions" does not contain "3"

  Scenario: Web console autocompletes queued entities after leader switchover
    Given a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE DOMAIN {{domain}};"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "created domain '{{domain}}'"
    And selector ".prompt-row" contains "{{domain}}"
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "CREATE SCHEMA switchover_before ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC"
    When selector ".prompt-row input" is filled with "CREATE RELAY orders SCHEMA switchover_"
    Then selector ".suggestions" contains "switchover_before"
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then node "{{old_leader}}" eventually reports leader "{{new_leader}}"
    And selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".terminal" contains "connected to leader '{{new_leader}}'"
    And selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "CREATE SCHEMA switchover_after ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC" exactly 2 times
    When selector ".prompt-row input" is filled with "CREATE RELAY orders SCHEMA switchover_"
    Then selector ".suggestions" contains "switchover_before"
    And selector ".suggestions" contains "switchover_after"

  Scenario: Web console renders live domain list in the domain selector
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PACED DOMAIN {{domain}}_paced WITH PERIOD 30s SKEW 1s;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".domain-select" contains "{{domain}}"
    When selector ".domain-select" is clicked
    Then selector ".domain-menu" contains "{{domain}}"
    And selector ".domain-menu" contains "{{domain}}_paced"
    When selector ".prompt-row input" is filled with "LIST DOMAINS;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "LIST DOMAINS;"
    And selector ".terminal" contains "{{domain}} pace=UNPACED status=STOPPED"
    And selector ".terminal" contains "{{domain}}_paced pace=PACED status=STOPPED"

  Scenario: Web console starts and stops the active domain with the lifecycle button
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".summary-row" contains "STOPPED"
    When selector ".topbar-domain-state-button" is clicked
    Then selector ".terminal" contains "START;"
    And selector ".terminal" contains "starting domain '{{domain}}'"
    And selector ".summary-row" contains "RUNNING"
    When selector ".topbar-domain-state-button" is clicked
    Then selector ".terminal" contains "STOP;"
    And selector ".terminal" contains "stopped domain '{{domain}}'"
    And selector ".summary-row" contains "STOPPED"

  Scenario Outline: Web console resource upload reports the browser form creation cause
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "refused_form" containing
      """
      {"record.txt": "record"}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE browser_bundle;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".nav-item.resources:has-text('browser_bundle')" is clicked
    Then selector ".resource-dialog" contains "browser_bundle"
    When the browser refuses new upload forms with "form storage unavailable"
    And selector ".resource-dialog .file-upload-input" uploads resource directory "refused_form"
    Then selector ".resource-upload-status" contains "form storage unavailable"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Web console opens resource upload dialog and uploads a version
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "console_upload_dir" containing
      """
      {
        "alpha.txt": "alpha",
        "nested/beta.txt": "beta"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE console_bundle;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "follower"
    When leadership is transferred from node "{{follower}}" to node "{{leader}}"
    And the web console is opened on node "{{follower}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".terminal" contains "connected to leader '{{leader}}'"
    And selector ".graph-error" contains "NO ACTIVE DATAFLOW GRAPH"
    And selector ".nav-item.resources" contains "console_bundle"
    When selector ".nav-item.resources:has-text('console_bundle')" is clicked
    Then selector ".resource-dialog" contains "console_bundle"
    And selector ".resource-dialog" contains "VERSIONS"
    When selector ".resource-dialog .file-upload-input" uploads resource directory "console_upload_dir"
    Then selector ".resource-upload-status" contains "uploaded resource version 1"
    And selector ".resource-version-list" contains "version 1"
    And selector ".resource-version-list" contains "2 files"
    And selector ".resource-version-list" contains "nested"
    And selector ".resource-version-list" contains "nested/beta.txt"
    When selector ".modal-scrim" is clicked by script
    Then selector ".resource-dialog" does not exist

  Scenario Outline: Web console uploads a version after its leader refused the upload start before proposing it
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "console_refused_start_dir" containing
      """
      {
        "alpha.txt": "alpha"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE console_bundle;
      """
    Then the current leader node is saved as placeholder "leader"
    When the web console is opened on node "{{leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".nav-item.resources" contains "console_bundle"
    Given node "{{leader}}" refuses its next resource upload start as a leader that could not confirm its lease
    When selector ".nav-item.resources:has-text('console_bundle')" is clicked
    Then selector ".resource-dialog" contains "console_bundle"
    When selector ".resource-dialog .file-upload-input" uploads resource directory "console_refused_start_dir"
    Then selector ".resource-upload-status" contains "uploaded resource version 1"
    And node "{{leader}}" refused a resource upload start
    And selector ".resource-version-list" contains "version 1"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Web console shows the latest completed resource version and the usages bound to each version
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "lookup_v1" containing
      """
      {
        "lookup.jsonl": "{\"id\":\"one\",\"value\":1}\n"
      }
      """
    And node "node-1" has resource directory "lookup_v2" containing
      """
      {
        "lookup.jsonl": "{\"id\":\"one\",\"value\":2}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE lookup_bundle;
      CREATE SCHEMA lookup_entry (id STRING, value I64);
      CREATE WIRE JSON SCHEMA lookup_wire MODE STRICT (id string, value integer);
      CREATE WIRE JSON CODEC lookup_codec FROM WIRE SCHEMA lookup_wire TO SCHEMA lookup_entry;
      """
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".nav-item.resources:has-text('lookup_bundle')" contains "catalog"
    When selector ".nav-item.resources:has-text('lookup_bundle')" is clicked
    And selector ".resource-dialog .file-upload-input" uploads resource directory "lookup_v1"
    Then selector ".resource-upload-status" contains "uploaded resource version 1"
    And selector ".nav-item.resources:has-text('lookup_bundle')" contains "v1"
    And selector ".resource-version-row[data-version='1'] .resource-usage-list" contains "none"
    Given the leader node is configured with these Plexus commands
      """
      CREATE HASH MAP lookup_by_id KEY id FROM RESOURCE lookup_bundle VERSION 1 PATH 'lookup.jsonl' DECODE USING lookup_codec;
      CREATE HTTP CLIENT lookup_store MOUNT lookup_bundle VERSION 1 CONFIG {endpoint = 'http://127.0.0.1:1', timeout_ms = 5000};
      """
    When selector ".resource-dialog .file-upload-input" uploads resource directory "lookup_v2"
    Then selector ".resource-upload-status" contains "uploaded resource version 2"
    And selector ".resource-version-row[data-version='1'] .resource-usage-list" contains "HASH MAP lookup_by_id"
    And selector ".resource-version-row[data-version='1'] .resource-usage-list" contains "CLIENT lookup_store"
    And selector ".resource-version-row[data-version='2'] .resource-usage-list" contains "none"
    And selector ".nav-item.resources:has-text('lookup_bundle')" contains "v2"
    When selector ".modal-scrim" is clicked by script
    And selector ".prompt-row input" is filled with "REBIND RESOURCE lookup_bundle TO VERSION LATEST;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "rebound 2 of 2 usage(s) of resource 'lookup_bundle' to version 2 (latest)"
    When selector ".nav-item.resources:has-text('lookup_bundle')" is clicked
    Then selector ".terminal" contains "- kind=hash_map name=lookup_by_id version=2"
    And selector ".resource-version-row[data-version='2'] .resource-usage-list" contains "HASH MAP lookup_by_id"
    And selector ".resource-version-row[data-version='2'] .resource-usage-list" contains "CLIENT lookup_store"
    And selector ".resource-version-row[data-version='1'] .resource-usage-list" contains "none"
    And selector ".nav-item.resources:has-text('lookup_bundle')" contains "v2"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Web console lists each resource entry under the exact path it was uploaded with
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "spaced_upload_dir" containing
      """
      {
        "release notes.txt": "notes",
        "user guides/getting started.md": "guide"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE spaced_bundle;
      """
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".nav-item.resources:has-text('spaced_bundle')" is clicked
    And selector ".resource-dialog .file-upload-input" uploads resource directory "spaced_upload_dir"
    Then selector ".resource-upload-status" contains "uploaded resource version 1"
    And selector ".resource-version-row[data-version='1'] .resource-file-row:has(strong:text-is('release notes.txt'))" contains "file | 5 bytes | checksum"
    And selector ".resource-version-row[data-version='1'] .resource-file-row:has(strong:text-is('user guides/getting started.md'))" contains "file | 5 bytes | checksum"
    And selector ".resource-version-row[data-version='1'] .resource-file-row:has(strong:text-is('user guides'))" contains "directory"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Web console switches domains through the domain selector after REPL domain creation
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "CREATE UNPACED DOMAIN {{domain}};"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "created domain '{{domain}}'"
    And selector ".domain-select" contains "{{domain}}"
    When selector ".prompt-row input" is filled with "CREATE PACED DOMAIN {{domain}}_paced WITH PERIOD 30s SKEW 1s;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "created domain '{{domain}}_paced'"
    When selector ".domain-select" is clicked
    Then selector ".domain-menu" contains "{{domain}}_paced"
    When selector ".domain-menu [data-domain='{{domain}}_paced']" is clicked
    Then selector ".prompt-row" contains "{{domain}}_paced"
    And selector ".domain-select" contains "{{domain}}_paced"
    When selector ".domain-select" is clicked
    And selector ".domain-menu [data-domain='{{domain}}']" is clicked
    Then selector ".prompt-row" contains "{{domain}}"
    And selector ".domain-select" contains "{{domain}}"

  Scenario: Web console switches between domains without dataflow graphs
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UNPACED DOMAIN {{domain}}_empty;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-error" contains "NO ACTIVE DATAFLOW GRAPH"
    When selector ".domain-select" is clicked
    And selector ".domain-menu [data-domain='{{domain}}_empty']" is clicked
    Then selector ".prompt-row" contains "{{domain}}_empty"
    And selector ".domain-select" contains "{{domain}}_empty" for 1500 milliseconds
    And selector ".graph-error" contains "NO ACTIVE DATAFLOW GRAPH" for 1500 milliseconds
    When selector ".domain-select" is clicked
    And selector ".domain-menu [data-domain='{{domain}}']" is clicked
    Then selector ".prompt-row" contains "{{domain}}"
    And selector ".domain-select" contains "{{domain}}" for 1500 milliseconds
    And selector ".graph-error" contains "NO ACTIVE DATAFLOW GRAPH" for 1500 milliseconds

  Scenario: Web console keeps an empty selected domain when another domain has a graph
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications FROM http_notifications_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TO notifications INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE UNPACED DOMAIN {{domain}}_empty;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".domain-select" is clicked
    And selector ".domain-menu [data-domain='{{domain}}']" is clicked
    Then selector ".prompt-row" contains "{{domain}}"
    And selector ".graph-hit-layer" contains "http_notifications"
    When selector ".domain-select" is clicked
    And selector ".domain-menu [data-domain='{{domain}}_empty']" is clicked
    Then selector ".prompt-row" contains "{{domain}}_empty"
    And selector ".domain-select" contains "{{domain}}_empty"
    And selector ".domain-select" contains "{{domain}}_empty" for 2500 milliseconds
    And selector ".graph-error" contains "NO ACTIVE DATAFLOW GRAPH"
    And selector ".graph-hit-layer" does not contain "http_notifications"
    And selector ".graph-error" contains "NO ACTIVE DATAFLOW GRAPH" for 2500 milliseconds
    When selector ".domain-select" is clicked
    And selector ".domain-menu [data-domain='{{domain}}']" is clicked
    Then selector ".prompt-row" contains "{{domain}}"
    And selector ".graph-hit-layer" contains "http_notifications"

  Scenario: Web console initially selects a domain that has a graph
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}}_empty;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications FROM http_notifications_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TO notifications INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".prompt-row" contains "{{domain}}"
    And selector ".graph-hit-layer" contains "http_notifications"
    And selector ".graph-error" does not contain "NO ACTIVE DATAFLOW GRAPH"

  Scenario: Web console renders the active dataflow graph
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications FROM http_notifications_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TO notifications INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".prompt-row" contains "{{domain}}"
    And selector ".graph-hit-layer" contains "http_notifications"
    And selector ".graph-hit-layer" contains "notifications"
    And selector "path.graph-parametrizer-body" does not exist
    And selector ".graph-hit-layer" contains "ENDPOINT"
    And selector ".graph-hit-layer" contains "http_notifications_endpoint"
    And selector ".metrics-strip" does not exist
    And selector ".summary-metrics" contains "0B"

  Scenario: Web console sidebar reports live cluster totals
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA cluster_counter_event ( value STRING );
      CREATE RELAY cluster_counter_source SCHEMA cluster_counter_event UNPARAMETRIZED;
      CREATE RELAY cluster_counter_sink SCHEMA cluster_counter_event UNPARAMETRIZED;
      CREATE JUNCTION cluster_counter_forwarder
        FROM cluster_counter_source
        UNPARAMETRIZED
        TO cluster_counter_sink
          INHERIT ALL
          FLUSH IMMEDIATE;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".cluster-row:has-text('running')" contains "0"
    And selector ".cluster-row:has-text('nodes')" contains "1"
    And selector ".cluster-row:has-text('relays')" contains "2"
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    Then selector ".cluster-row:has-text('running')" contains "1"

  Scenario: Web console renders a parametrized correlator graph without overlaying the REPL
    Given a 1 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA left_profile (
        tenant STRING,
        first_name STRING,
        marker I64
      );
      CREATE SCHEMA right_profile (
        tenant STRING,
        first_name STRING,
        surname STRING
      );
      CREATE SCHEMA correlated_profile (
        tenant STRING,
        normalized_name STRING,
        left_marker I64,
        surname STRING
      );
      CREATE SCHEMA correlator_error (
        error_reference STRING,
        error_code STRING,
        error_message STRING,
        operation STRING,
        tenant STRING
      );
      CREATE SCHEMA profile_name_key (
        first_name STRING
      );
      CREATE WIRE JSON SCHEMA left_profile_wire MODE STRICT (
        tenant string,
        first_name string,
        marker integer
      );
      CREATE WIRE JSON SCHEMA right_profile_wire MODE STRICT (
        tenant string,
        first_name string,
        surname string
      );
      CREATE WIRE JSON CODEC left_profile_codec FROM WIRE SCHEMA left_profile_wire TO SCHEMA left_profile;
      CREATE WIRE JSON CODEC right_profile_codec FROM WIRE SCHEMA right_profile_wire TO SCHEMA right_profile;
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_left_profile_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY left_profiles SCHEMA left_profile PARAMETRIZED BY by_left_profile_ingestor;
      CREATE RELAY right_profiles SCHEMA right_profile PARAMETRIZED BY by_left_profile_ingestor;
      CREATE RELAY correlated_profiles SCHEMA correlated_profile PARAMETRIZED BY by_left_profile_ingestor;
      CREATE RELAY uncorrelated_left_profiles SCHEMA left_profile PARAMETRIZED BY by_left_profile_ingestor;
      CREATE RELAY uncorrelated_right_profiles SCHEMA right_profile PARAMETRIZED BY by_left_profile_ingestor;
      CREATE RELAY correlator_errors SCHEMA correlator_error PARAMETRIZED BY by_left_profile_ingestor;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT left_ingress ON edge PATH '/left';
      CREATE HTTP ENDPOINT right_ingress ON edge PATH '/right'; CREATE HTTP ENDPOINT INGESTOR left_profile_ingestor FROM left_ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING left_profile_codec TO left_profiles INHERIT ALL PARAMETRIZED BY by_left_profile_ingestor SET tenant = message.tenant FLUSH IMMEDIATE; CREATE HTTP ENDPOINT INGESTOR right_profile_ingestor FROM right_ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING right_profile_codec TO right_profiles INHERIT ALL PARAMETRIZED BY by_left_profile_ingestor SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CORRELATOR correlate_profiles
        LEFT FROM left_profiles
        RIGHT FROM right_profiles
        CORRELATE BY SCHEMA profile_name_key
          LEFT SET first_name = lower(left.first_name)
          RIGHT SET first_name = lower(right.first_name)
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT SEND TO uncorrelated_left_profiles, SEND TO uncorrelated_right_profiles
        PARAMETRIZED BY by_left_profile_ingestor
        TO correlated_profiles
        SET tenant = left.tenant,
          normalized_name = lower(left.first_name),
          left_marker = left.marker,
          surname = upper(right.surname)
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO correlator_errors
        SET error_reference = error.reference,
          error_code = error.class,
          error_message = error.message,
          operation = error.operation,
          tenant = left.tenant;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "left_profile_ingestor"
    And selector ".graph-hit-layer" contains "right_profile_ingestor"
    And selector ".graph-hit-layer" contains "correlate_profiles"
    And selector ".graph-hit-layer" contains "correlated_profiles"
    And graph edge from "left_profiles" to "correlate_profiles" is visible
    And graph edge from "right_profiles" to "correlate_profiles" is visible
    And graph edge from "correlate_profiles" to "correlated_profiles" is visible
    And graph action edge "correlation timeout" from "correlate_profiles" to "uncorrelated_left_profiles" is visible
    And graph action edge "correlation timeout" from "correlate_profiles" to "uncorrelated_right_profiles" is visible
    And graph action edge "message error" from "correlate_profiles" to "correlator_errors" is visible
    And selector ".graph-parametrizer-label" does not overlap selector ".relay-hit[data-label='left_profiles']"
    And selector ".graph-parametrizer-label" does not overlap selector ".relay-hit[data-label='correlated_profiles']"
    When the browser viewport is resized to 1290 by 560
    Then selector ".prompt-row" is pinned to viewport bottom
    And selector ".graph-panel" does not overlap selector ".prompt-row"
    When selector ".node-hit[data-label='correlate_profiles']" is clicked
    Then selector ".graph-action-menu" contains "CORRELATOR"
    And selector ".graph-action-menu" contains "DESCRIBE"
    When selector ".graph-action-menu button:has-text('DESCRIBE')" is clicked
    Then selector ".terminal" contains "DESCRIBE CORRELATOR correlate_profiles;"
    And selector ".terminal" contains "correlator: correlate_profiles"

  Scenario: Web console graph item actions execute typed Plexus commands
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications FROM http_notifications_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TO notifications INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "http_notifications"
    When selector ".node-hit.ingestor[data-label='http_notifications']" is clicked
    Then selector ".graph-action-menu" contains "INGESTOR"
    And selector ".graph-action-menu" contains "DESCRIBE"
    And selector ".graph-action-menu" contains "SHOW CREATE"
    When selector ".graph-action-menu button:has-text('DESCRIBE')" is clicked
    Then selector ".terminal" contains "DESCRIBE INGESTOR http_notifications;"
    And selector ".terminal" contains "ingestor: http_notifications"
    When selector ".node-hit.ingestor[data-label='http_notifications']" is clicked
    And selector ".graph-action-menu button:has-text('SHOW CREATE')" is clicked
    Then selector ".terminal" contains "SHOW CREATE INGESTOR http_notifications;"
    And selector ".terminal" contains "CREATE HTTP ENDPOINT INGESTOR http_notifications"
    When selector ".relay-hit:has-text('notifications')" is clicked by script
    Then selector ".graph-action-menu" contains "RELAY"
    And selector ".graph-action-menu" contains "DESCRIBE"
    And selector ".graph-action-menu" contains "SUBSCRIBE"
    When selector ".graph-action-menu button:has-text('DESCRIBE')" is clicked
    Then selector ".terminal" contains "DESCRIBE RELAY notifications;"
    And selector ".terminal" does not contain "expected WHERE"
    When selector ".relay-hit:has-text('notifications')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-dialog" contains "Create subscription"
    And selector ".create-selected-relay" contains "notifications"

  Scenario: Web console graph relay subscribe streams in a REPL peer tab
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications FROM http_notifications_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TO notifications INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "notifications"
    When selector ".relay-hit:has-text('notifications')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-selected-relay" contains "notifications"
    And selector ".create-field-refs [data-value='user_id']" contains "I64"
    And selector ".create-field-refs" does not contain "created_at"
    When selector ".create-field-refs [data-value='user_id']" is clicked
    Then selector ".create-filter" has value "input.user_id"
    When selector ".create-filter" is filled with ""
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".subscription-tab[data-subscription-state='active']" contains "NOTIFICATIONS"
    And selector ".terminal" does not contain "using domain"
    And selector ".terminal" does not contain "connected to leader"
    And selector ".terminal" does not contain "SUBSCRIBE notifications;"
    And selector ".terminal" does not contain "parse error"
    When selector ".subscription-tab:has-text('NOTIFICATIONS') .tab-close" is clicked
    Then selector ".subscription-tab:has-text('NOTIFICATIONS')" eventually disappears
    When selector ".relay-hit:has-text('notifications')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-selected-relay" contains "notifications"
    When selector ".create-filter" is filled with "true"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".subscription-tab[data-subscription-state='active']" contains "NOTIFICATIONS"
    And selector ".terminal" does not contain "parse error"
    When selector ".subscription-tab:has-text('NOTIFICATIONS') .tab-close" is clicked
    Then selector ".subscription-tab:has-text('NOTIFICATIONS')" eventually disappears

  @client_wire13
  Scenario Outline: Web console shows a failed subscription without opening a live tab
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "notifications"
    When selector ".relay-hit:has-text('notifications')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-selected-relay" contains "notifications"
    When selector ".create-filter" is filled with "input.user_id = 'wrong type'"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Failed"
    When selector ".create-close" is clicked
    Then selector ".terminal" contains "error:"
    And selector ".repl-toolbar" does not contain "NOTIFICATIONS"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Web console keeps multiple filtered relay subscription tabs isolated
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE SCHEMA notification ( tenant STRING, user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest'; CREATE HTTP ENDPOINT INGESTOR http_notifications FROM http_notifications_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TO notifications INHERIT ALL PARAMETRIZED BY by_http_notifications SET tenant = message.tenant FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "notifications"
    When selector ".relay-hit:has-text('notifications')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-selected-relay" contains "notifications"
    When selector ".create-filter" is filled with "input.tenant = 'acme'"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".repl-toolbar" contains "NOTIFICATIONS"
    When selector ".relay-hit:has-text('notifications')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-selected-relay" contains "notifications"
    When selector ".create-filter" is filled with "input.tenant = 'beta'"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".repl-toolbar" contains "ACME"
    And selector ".repl-toolbar" contains "BETA"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":42}
      """
    Then selector ".terminal" does not contain "acme"
    And selector ".terminal" does not contain "[events]"
    And selector ".terminal" does not contain "subscription ["
    And selector ".terminal" does not contain "from ["
    When http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","user_id":7}
      """
    Then selector ".terminal" contains 'key={"tenant":"beta"} payload={'
    And selector ".terminal" contains "beta"
    And selector ".terminal" contains "user_id"
    And selector ".terminal" contains "7"
    And selector ".terminal" does not contain "acme"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":99}
      """
    Then selector ".terminal" does not contain "acme"
    And selector ".terminal" does not contain "99"
    And selector ".terminal" does not contain "[events]"
    And selector ".terminal" does not contain "subscription ["
    And selector ".terminal" does not contain "from ["

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Web console relay subscription tab shows each HTTP-ingested payload once
    Given a 1 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT raw_metrics_endpoint ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR raw_metrics_ingestor FROM raw_metrics_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".relay-hit:has-text('raw_metrics')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-selected-relay" contains "raw_metrics"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".repl-toolbar" contains "RAW_METRICS"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":3}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":4}
      """
    Then selector ".terminal" contains ":1}"
    And selector ".terminal" contains ":2}"
    And selector ".terminal" contains ":3}"
    And selector ".terminal" contains ":4}"
    And selector ".terminal" contains ":1}" exactly 1 times
    And selector ".terminal" contains ":2}" exactly 1 times
    And selector ".terminal" contains ":3}" exactly 1 times
    And selector ".terminal" contains ":4}" exactly 1 times

  @client_wire13
  Scenario: Web console restores an acknowledged relay tab after leader movement
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT raw_metrics_endpoint ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR raw_metrics_ingestor FROM raw_metrics_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".relay-hit:has-text('raw_metrics')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    Then selector ".terminal" contains ":1}"
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then selector ".terminal" contains "delivery interrupted"
    And selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2}
      """
    Then selector ".terminal" contains ":2}"

  @client_wire13
  Scenario Outline: Web console bounds a busy relay tab and keeps its REPL responsive
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT raw_metrics_endpoint ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR raw_metrics_ingestor FROM raw_metrics_endpoint MODE ACK MAX 8 ACK TIMEOUT 60s ON QUIESCE REJECT RETRY AFTER 1s DECODE USING metric_codec TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".relay-hit:has-text('raw_metrics')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When 270 metric http payloads are posted with acknowledgement, 4 at a time, to host "http-{{test_id}}.example.com" path "/metrics"
    Then selector ".terminal" contains ":270}"
    And selector ".terminal .term-line" has at most 256 elements
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    And selector ".prompt-row input" is filled with "SHOW CLUSTER STATUS;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "SHOW CLUSTER STATUS;"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire13
  Scenario Outline: Web console shows a slow busy relay's final row once its posts are acknowledged
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT raw_metrics_endpoint ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR raw_metrics_ingestor FROM raw_metrics_endpoint MODE ACK MAX 8 ACK TIMEOUT 60s ON QUIESCE REJECT RETRY AFTER 1s DECODE USING metric_codec TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".relay-hit:has-text('raw_metrics')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    Given relay owner fan-out for domain "{{domain}}" waits "3s" before each batch
    When 20 metric http payloads are posted with acknowledgement, 1 at a time, to host "http-{{test_id}}.example.com" path "/metrics"
    Then selector ".terminal" contains ":20}"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire35
  Scenario Outline: Web console ends a refused restoration when its relay disappeared or changed
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE SCHEMA changed_metric ( value I64 );
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION live_metrics TO raw_metrics;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When the next web console session requests are held
    And the web console loses its session connection
    Then the replacement web console session requests are held
    When these Plexus commands are executed on the leader node
      """
      <change>
      """
    And the held replacement web console session requests are released
    Then selector ".subscription-tab[data-subscription-state='ended']" contains "RAW_METRICS"
    And selector ".terminal" contains "restoration ended (<cause>)" exactly 1 times
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Then selector ".terminal" does not contain "restoration ended"
    When selector ".subscription-tab:has-text('RAW_METRICS') .tab-close" is clicked
    Then selector ".repl-toolbar" does not contain "RAW_METRICS"

    Examples:
      | cluster_size | change                                             | cause         |
      | 1            | DROP RELAY raw_metrics;                            | RelayNotFound |
      | 3            | DROP RELAY raw_metrics;                            | RelayNotFound |
      | 1            | ALTER RELAY raw_metrics SET SCHEMA changed_metric; | RelayChanged  |
      | 3            | ALTER RELAY raw_metrics SET SCHEMA changed_metric; | RelayChanged  |

  @client_wire35
  Scenario Outline: Web console reports a transient restoration refusal in its tab and retries it
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION live_metrics TO raw_metrics;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When every node refuses the next subscription it is asked to open as unavailable
    And the web console loses its session connection
    Then selector ".terminal" contains "restoration refused (Unavailable); retry in 1s" exactly 1 times
    And selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Then selector ".terminal" does not contain "restoration refused"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Web console keeps the operator's pane when it restores a relay tab
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION kept_pane TO raw_metrics;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab.active[data-subscription-state='active']" contains "RAW_METRICS"
    When the next web console session requests are held
    And the web console loses its session connection
    Then the replacement web console session requests are held
    And selector ".subscription-tab[data-subscription-state='restoring']" contains "RAW_METRICS"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Then selector ".repl-toolbar button.tab.active" contains "PLEXUS REPL"
    When the held replacement web console session requests are released
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    And selector ".repl-toolbar button.tab.active" contains "PLEXUS REPL"
    And selector ".terminal" contains "CREATE SUBSCRIPTION kept_pane TO raw_metrics;"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire13
  Scenario: Closing an interrupted relay tab cancels its restoration
    Given a 1 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      START;
      """
    Then the current leader node is saved as placeholder "stopped_node"
    When the web console is opened on node "{{stopped_node}}"
    Then selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".relay-hit:has-text('raw_metrics')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When node "{{stopped_node}}" is stopped
    Then selector ".terminal" contains "delivery interrupted"
    When selector ".subscription-tab:has-text('RAW_METRICS') .tab-close" is clicked
    Then selector ".repl-toolbar" does not contain "RAW_METRICS"
    When node "{{stopped_node}}" is started
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".repl-toolbar" does not contain "RAW_METRICS"

  @client_wire24
  Scenario Outline: Web console ends a relay tab the server ended and resubscribes it on request
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id I64, secret STRING );
      CREATE SCHEMA secret_event ( id I64, secret STRING SENSITIVE );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id integer, secret string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge ended-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TO events SET id = message.id, secret = message.secret UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".graph-hit-layer" contains "events"
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION watch TO events;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-state='active']" contains "EVENTS"
    When http payload is posted to host "ended-{{test_id}}.example.com" path "/events"
      """
      {"id":1,"secret":"public"}
      """
    Then selector ".terminal" contains "public"
    When this Plexus command request is executed on the leader node
      """
      ALTER RELAY events SET SCHEMA secret_event;
      """
    Then selector ".subscription-tab[data-subscription-state='ended']" contains "EVENTS"
    And selector ".terminal" contains "was redefined"
    And selector ".terminal" contains "public"
    When selector ".subscription-tab[data-subscription-state='ended'] .tab-resubscribe" is clicked
    Then selector ".subscription-tab[data-subscription-state='active']" contains "EVENTS"
    When http payload is posted to host "ended-{{test_id}}.example.com" path "/events"
      """
      {"id":2,"secret":"hidden"}
      """
    Then selector ".terminal" contains '"id":2'
    And selector ".terminal" does not contain "hidden"
    When these Plexus commands are executed on the leader node
      """
      DROP INGESTOR event_ingestor;
      DROP RELAY events;
      """
    Then selector ".subscription-tab[data-subscription-state='ended']" contains "EVENTS"
    And selector ".terminal" contains "no longer exists"
    When selector ".subscription-tab[data-subscription-state='ended'] .tab-resubscribe" is clicked
    Then selector ".terminal" contains "does not exist in domain"
    And selector ".subscription-tab[data-subscription-state='ended']" contains "EVENTS"
    When selector ".subscription-tab:has-text('EVENTS') .tab-close" is clicked
    Then selector ".subscription-tab:has-text('EVENTS')" eventually disappears

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_wire24
  Scenario: Web console restores a relay tab after its transaction finished while it reconnected
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT raw_metrics_endpoint ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR raw_metrics_ingestor FROM raw_metrics_endpoint MODE ACK MAX 8 ACK TIMEOUT 30s ON QUIESCE REJECT RETRY AFTER 1s DECODE USING metric_codec TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}" through resettable endpoint "console"
    Then selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION restored_metrics TO raw_metrics;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    And selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When the next web console session frames are held
    And the stallable endpoint "console" resets its connections
    Then the replacement web console session frames are held
    When the held replacement web console session frames are released
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Then the web console prompt is ready for input
    Given command response delivery on node "{{old_leader}}" pauses after execution
    When selector ".prompt-row input" is filled with "REVERT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then the command response delivery pause on node "{{old_leader}}" is reached
    When selector ".subscription-tab .tab-main[data-subscription-title='raw_metrics']" is clicked by script
    And leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then selector ".terminal" contains "delivery interrupted"
    When the command response delivery pause on node "{{old_leader}}" is released
    And selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Then selector ".terminal" contains "connected to leader '{{new_leader}}'"
    And selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Then selector ".terminal" contains "transaction reverted: dropped 0 command(s);"
    And selector ".prompt-row" does not contain "{{domain}} tx"
    When selector ".subscription-tab .tab-main[data-subscription-title='raw_metrics']" is clicked by script
    When one http payload is posted with a completed graph acknowledgement to node "node-1" host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":7}
      """
    Then selector ".terminal" contains ":7}" exactly 1 times

  @client_wire24
  Scenario: Web console restores a relay tab before it attaches its open transaction again
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT raw_metrics_endpoint ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR raw_metrics_ingestor FROM raw_metrics_endpoint MODE ACK MAX 8 ACK TIMEOUT 30s ON QUIESCE REJECT RETRY AFTER 1s DECODE USING metric_codec TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}"
    Then selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION restored_metrics TO raw_metrics;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    And selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When selector ".subscription-tab .tab-main[data-subscription-title='raw_metrics']" is clicked by script
    And leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then selector ".terminal" contains "delivery interrupted"
    And selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When one http payload is posted with a completed graph acknowledgement to node "node-1" host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":8}
      """
    Then selector ".terminal" contains ":8}" exactly 1 times
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Then selector ".terminal" contains "connected to leader '{{new_leader}}'"
    And selector ".prompt-row" contains "{{domain}} tx"

  @client_wire24
  Scenario Outline: Web console restores a relay tab and transaction after a gated reconnect
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT raw_metrics_endpoint ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR raw_metrics_ingestor FROM raw_metrics_endpoint MODE ACK MAX 8 ACK TIMEOUT 30s ON QUIESCE REJECT RETRY AFTER 1s DECODE USING metric_codec TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When the web console is opened on node "{{leader}}" through resettable endpoint "console"
    Then selector ".graph-hit-layer" contains "raw_metrics"
    When selector ".prompt-row input" is filled with "CREATE SUBSCRIPTION restored_metrics TO raw_metrics;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    And selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When the next web console session frames are held
    And the stallable endpoint "console" resets its connections
    Then the replacement web console session frames are held
    When the held replacement web console session frames are released
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Then the web console prompt is ready for input
    When selector ".prompt-row input" is filled with "CREATE SCHEMA after_reconnect ( value I64 );"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC"
    And the web console reports each acknowledged clock attachment for domain "{{domain}}" exactly once per session after at least 2 sessions
    When selector ".subscription-tab .tab-main[data-subscription-title='raw_metrics']" is clicked by script
    Then selector ".subscription-tab[data-subscription-state='active']" contains "RAW_METRICS"
    When one http payload is posted with a completed graph acknowledgement to node "{{leader}}" host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":8}
      """
    Then selector ".terminal" contains ":8}" exactly 1 times
    When selector ".repl-toolbar button:has-text('Plexus REPL')" is clicked
    Then selector ".prompt-row" contains "{{domain}} tx"
    When selector ".transaction-indicator" is pressed with "Enter"
    Then selector ".transaction-inspector .inspector-summary" contains "1 accepted"
    And selector ".transaction-inspector .inspector-item[data-name='after_reconnect']" contains "SCHEMA"
    When selector ".transaction-inspector button[aria-label='Close transaction inspector']" is pressed with "Enter"
    And selector ".prompt-row input" is filled with "COMMIT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "quiesce level: DYNAMIC" exactly 2 times
    And selector ".prompt-row" does not contain "{{domain}} tx"
    When selector ".prompt-row input" is filled with "SHOW CREATE SCHEMA after_reconnect;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains
      """
      CREATE SCHEMA after_reconnect (
        value I64
      );
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Web console keeps relay subscription histories isolated while switching tabs
    Given a 1 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric (
        value I32,
        rust_keep BOOL,
        go_keep BOOL
      );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        value integer,
        rust_keep boolean,
        go_keep boolean
      );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY rust_filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY go_filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT raw_metrics_endpoint ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR raw_metrics_ingestor FROM raw_metrics_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA rust_filter_key (value I32);
      CREATE DEDUPLICATOR rust_filter FROM raw_metrics FILTER WHERE input.rust_keep DEDUPLICATE ON SCHEMA rust_filter_key INHERIT value MAX TIME 10m UNPARAMETRIZED TO rust_filtered_metrics INHERIT ALL FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA go_filter_key (value I32);
      CREATE DEDUPLICATOR go_filter FROM rust_filtered_metrics FILTER WHERE input.go_keep DEDUPLICATE ON SCHEMA go_filter_key INHERIT value MAX TIME 10m UNPARAMETRIZED TO go_filtered_metrics INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "raw_metrics"
    And selector ".graph-hit-layer" contains "rust_filtered_metrics"
    And selector ".graph-hit-layer" contains "go_filtered_metrics"
    When selector ".relay-hit:has-text('raw_metrics')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-selected-relay" contains "raw_metrics"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".repl-toolbar" contains "RAW_METRICS"
    When selector ".relay-hit:has-text('rust_filtered_metrics')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-selected-relay" contains "rust_filtered_metrics"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".repl-toolbar" contains "RUST_FILTERED_METRICS"
    When selector ".relay-hit:has-text('go_filtered_metrics')" is clicked by script
    And selector ".graph-action-menu button:has-text('SUBSCRIBE')" is clicked
    Then selector ".create-selected-relay" contains "go_filtered_metrics"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    Then selector ".repl-toolbar" contains "GO_FILTERED_METRICS"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"rust_keep":false,"go_keep":false}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2,"rust_keep":true,"go_keep":false}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":3,"rust_keep":false,"go_keep":false}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":4,"rust_keep":true,"go_keep":true}
      """
    Then selector ".terminal" contains 'value":4'
    And selector ".terminal" contains 'value":4' exactly 1 times
    And selector ".terminal" does not contain 'value":1'
    And selector ".terminal" does not contain 'value":2'
    And selector ".terminal" does not contain 'value":3'
    When selector ".subscription-tab .tab-main[data-subscription-title='rust_filtered_metrics']" is clicked by script
    Then selector ".terminal" contains 'value":2'
    And selector ".terminal" contains 'value":4'
    And selector ".terminal" contains 'value":2' exactly 1 times
    And selector ".terminal" contains 'value":4' exactly 1 times
    And selector ".terminal" does not contain 'value":1'
    And selector ".terminal" does not contain 'value":3'
    When selector ".subscription-tab .tab-main[data-subscription-title='raw_metrics']" is clicked by script
    Then selector ".terminal" contains 'value":1'
    And selector ".terminal" contains 'value":2'
    And selector ".terminal" contains 'value":3'
    And selector ".terminal" contains 'value":4'
    And selector ".terminal" contains 'value":1' exactly 1 times
    And selector ".terminal" contains 'value":2' exactly 1 times
    And selector ".terminal" contains 'value":3' exactly 1 times
    And selector ".terminal" contains 'value":4' exactly 1 times
    When selector ".subscription-tab .tab-main[data-subscription-title='go_filtered_metrics']" is clicked by script
    Then selector ".terminal" contains 'value":4'
    And selector ".terminal" contains 'value":4' exactly 1 times
    And selector ".terminal" does not contain 'value":1'
    And selector ".terminal" does not contain 'value":2'
    And selector ".terminal" does not contain 'value":3'

  Scenario: Web console graph processor actions describe deduplicators and reorderers
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY priority_notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY default_notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY ordered_notifications SCHEMA notification UNPARAMETRIZED;
      CREATE DEDUPLICATOR route_notifications FROM notifications DEDUPLICATE ON SCHEMA notification INHERIT ALL MAX TIME 10m UNPARAMETRIZED TO priority_notifications INHERIT ALL WHERE user_id = 1 FLUSH EACH 100ms MAX BATCH SIZE 1MiB TO default_notifications INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE REORDERER order_notifications FROM default_notifications BY SCHEMA notification INHERIT ALL MAX TIME 10s UNPARAMETRIZED TO ordered_notifications INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "route_notifications"
    And selector ".graph-hit-layer" contains "order_notifications"
    When selector ".node-hit:has-text('route_notifications')" is clicked
    Then selector ".graph-action-menu" contains "DEDUPLICATOR"
    And selector ".graph-action-menu" contains "DESCRIBE"
    When selector ".graph-action-menu button:has-text('DESCRIBE')" is clicked
    Then selector ".terminal" contains "DESCRIBE DEDUPLICATOR route_notifications;"
    And selector ".terminal" contains "deduplicator: route_notifications"
    When selector ".node-hit:has-text('order_notifications')" is clicked
    Then selector ".graph-action-menu" contains "REORDERER"
    And selector ".graph-action-menu" contains "DESCRIBE"
    When selector ".graph-action-menu button:has-text('DESCRIBE')" is clicked
    Then selector ".terminal" contains "DESCRIBE REORDERER order_notifications;"
    And selector ".terminal" contains "reorderer: order_notifications"

  Scenario: Web console shows graph client error status
    Given a 3 node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications FROM http_notifications_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TO notifications INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG { addr = '{{zeromq_emit_addr}}', bind = 'false', max_message_size = '16777216' };
      CREATE ZEROMQ PUSH EMITTER zeromq_notifications FROM notifications TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And the web console is opened on the leader node
    Then graph item "http_notifications" has status "OK"
    And graph item "zeromq_notifications" has status "OK"
    When ingestor "http_notifications" enters fault mode
    Then graph item "http_notifications" has status "ERROR"
    When ingestor "http_notifications" leaves fault mode
    Then graph item "http_notifications" has status "OK"
    When emitter "zeromq_notifications" enters stall mode
    And http payload is posted to host "api.example.com" path "/ingest"
      """
      {"user_id":42}
      """
    Then graph item "zeromq_notifications" has status "ERROR"
    When emitter "zeromq_notifications" leaves fault mode
    Then graph item "zeromq_notifications" has status "OK"

  Scenario: Web console renders active domain entities beside the graph
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE fraud_model;
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE HTTP CLIENT http_main CONFIG { endpoint = 'http://example.com/ingest', timeout_ms = 5000};
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest';
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE HTTP ENDPOINT INGESTOR http_notifications FROM http_notifications_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TO notifications INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".nav-list" contains "notification"
    And selector ".nav-list" contains "notification_wire"
    And selector ".nav-list" contains "notification_codec"
    And selector ".nav-list" contains "http_main"
    And selector ".nav-list" contains "edge"
    And selector ".nav-list" contains "http_notifications_endpoint"
    And selector ".nav-list" contains "fraud_model"
    And selector ".nav-list" does not contain "event_raw"
    When selector ".nav-item:has-text('http_notifications_endpoint')" is clicked
    Then selector ".terminal" contains "DESCRIBE ENDPOINT http_notifications_endpoint;"
    And selector ".terminal" contains "endpoint: http_notifications_endpoint"
    And selector ".terminal" contains "path: /ingest"

  Scenario: Web console receives graph snapshots after it is already connected
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-error" contains "NO ACTIVE DATAFLOW GRAPH"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications FROM http_notifications_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TO notifications INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    Then selector ".graph-hit-layer" contains "http_notifications"
    And selector ".graph-hit-layer" contains "notifications"
    And selector ".graph-hit-layer" contains "ENDPOINT"
    And selector ".graph-hit-layer" contains "http_notifications_endpoint"

  Scenario: Web console lays out datalake-style source edges and long nodes
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA activity (
        tenant_id STRING,
        device_id STRING,
        event_type STRING,
        value STRING
      );
      CREATE WIRE JSON SCHEMA activity_wire MODE STRICT (
        tenant_id string,
        device_id string,
        event_type string,
        value string
      );
      CREATE WIRE JSON CODEC activity_codec FROM WIRE SCHEMA activity_wire TO SCHEMA activity;
      CREATE IF NOT EXISTS SCHEMA device_branch ( tenant_id STRING, device_id STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_iot_device_activity SCHEMA device_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY device_activity_landing SCHEMA activity PARAMETRIZED BY by_iot_device_activity;
      CREATE RELAY edge_activity_landing SCHEMA activity PARAMETRIZED BY by_iot_device_activity;
      CREATE RELAY auth_activity_landing SCHEMA activity PARAMETRIZED BY by_iot_device_activity;
      CREATE RELAY edge_activity_enriched_landing SCHEMA activity PARAMETRIZED BY by_iot_device_activity;
      CREATE RELAY edge_connect_events SCHEMA activity PARAMETRIZED BY by_iot_device_activity;
      CREATE RELAY edge_disconnect_events SCHEMA activity PARAMETRIZED BY by_iot_device_activity;
      CREATE RELAY security_events SCHEMA activity PARAMETRIZED BY by_iot_device_activity;
      CREATE RELAY connected_sessions SCHEMA activity PARAMETRIZED BY by_iot_device_activity;
      CREATE RELAY location_distance_alerts SCHEMA activity PARAMETRIZED BY by_iot_device_activity;
      CREATE KAFKA CLIENT kafka_auth CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      CREATE MQTT CLIENT mqtt_devices CONFIG { addr = 'mqtt://127.0.0.1:1883' };
      CREATE NATS CLIENT nats_edge CONFIG { addr = 'nats://127.0.0.1:4222', max_message_size = 1048576 };
      CREATE S3 CLIENT s3_lakehouse CONFIG {
        endpoint = 'http://127.0.0.1:9900',
        region = 'us-east-1',
        access_key_id = 'rustfsadmin',
        secret_access_key = 'rustfsadmin',
        path_style_access = true
      };
      CREATE ICEBERG_REST CLIENT lakehouse_catalog CONFIG {
        uri = 'http://127.0.0.1:8181',
        warehouse = 's3://nervix-iceberg/warehouse'
      }; CREATE MQTT TOPIC INGESTOR iot_device_activity
        FROM mqtt_devices TOPIC 'datalake/device_activity' INSTANCES 2 SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING activity_codec
        TO device_activity_landing
        INHERIT ALL
        PARAMETRIZED BY by_iot_device_activity
        SET tenant_id = message.tenant_id, device_id = message.device_id
        FLUSH EACH 250ms MAX BATCH SIZE 512kb; CREATE NATS SUBJECT INGESTOR edge_server_activity
        FROM nats_edge SUBJECT 'datalake_edge_activity' QUEUE GROUP 'datalake_edge_servers' INSTANCES 2 MODE NO ACK
        ON QUIESCE DROP DECODE USING activity_codec
        TO edge_activity_landing
        INHERIT ALL
        PARAMETRIZED BY by_iot_device_activity
        SET tenant_id = message.tenant_id, device_id = message.device_id
        FLUSH EACH 250ms MAX BATCH SIZE 512kb; CREATE KAFKA TOPIC INGESTOR auth_server_activity
        FROM kafka_auth TOPIC 'datalake_auth_activity' OFFSET BY CONSUMER GROUP 'datalake_demo_auth' START AT LATEST INSTANCES 4 MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING activity_codec
        TO auth_activity_landing
        INHERIT ALL
        PARAMETRIZED BY by_iot_device_activity
        SET tenant_id = message.tenant_id, device_id = message.device_id
        FLUSH EACH 250ms MAX BATCH SIZE 512kb;
      CREATE DEDUPLICATOR connect_without_authorization FROM auth_activity_landing
        DEDUPLICATE ON SCHEMA activity INHERIT ALL
        MAX TIME 30m
        PARAMETRIZED BY by_iot_device_activity
        TO security_events
        INHERIT ALL
        FLUSH EACH 250ms MAX BATCH SIZE 512kb;
      CREATE DEDUPLICATOR connection_distance_alert_mapper FROM device_activity_landing
        DEDUPLICATE ON SCHEMA activity INHERIT ALL
        MAX TIME 30m
        PARAMETRIZED BY by_iot_device_activity
        TO connected_sessions
        INHERIT ALL
        FLUSH EACH 250ms MAX BATCH SIZE 512kb;
      CREATE DEDUPLICATOR location_distance_alert_mapper FROM device_activity_landing
        DEDUPLICATE ON SCHEMA activity INHERIT ALL
        MAX TIME 30m
        PARAMETRIZED BY by_iot_device_activity
        TO location_distance_alerts
        INHERIT ALL
        FLUSH EACH 250ms MAX BATCH SIZE 512kb;
      CREATE DEDUPLICATOR edge_location_lookup FROM edge_activity_landing
        DEDUPLICATE ON SCHEMA activity INHERIT ALL
        MAX TIME 30m
        PARAMETRIZED BY by_iot_device_activity
        TO edge_activity_enriched_landing
        INHERIT ALL
        FLUSH EACH 250ms MAX BATCH SIZE 512kb;
      CREATE DEDUPLICATOR edge_activity_splitter FROM edge_activity_enriched_landing
        DEDUPLICATE ON SCHEMA activity INHERIT ALL
        MAX TIME 30m
        PARAMETRIZED BY by_iot_device_activity
        TO edge_connect_events
        INHERIT ALL
        WHERE event_type = "connect"
        FLUSH EACH 250ms MAX BATCH SIZE 512kb
        TO edge_disconnect_events
        INHERIT ALL
        WHERE event_type = "disconnect"
        FLUSH EACH 250ms MAX BATCH SIZE 512kb
        TO edge_connect_events
        INHERIT ALL
        FLUSH EACH 250ms MAX BATCH SIZE 512kb;
      CREATE KAFKA TOPIC EMITTER kafka_security_events FROM security_events TO kafka_auth TOPIC 'datalake_security_events' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING activity_codec
        INHERIT ALL
        FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE ICEBERG TABLE EMITTER iceberg_connected_sessions FROM connected_sessions DETACHED TO s3_lakehouse TABLE 'datalake_connected_sessions' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/datalake_connected_sessions' CATALOG lakehouse_catalog COMMIT EACH 1m MAX SIZE 512MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'tenant_id' = input.tenant_id, 'device_id' = input.device_id, 'event_type' = input.event_type, 'value' = input.value } FLUSH EACH 10s MAX BATCH SIZE 8MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And graph edge from "kafka_auth" to "auth_server_activity" is visible
    And graph edge from "kafka_auth" to "auth_server_activity" has exact hover target
    And graph edge from "mqtt_devices" to "iot_device_activity" is visible
    And graph edge from "nats_edge" to "edge_server_activity" is visible
    And graph edge from "auth_activity_landing" to "connect_without_authorization" is visible
    And graph edge from "auth_activity_landing" to "connect_without_authorization" has target plug at least 64 pixels
    And graph edge from "connect_without_authorization" to "security_events" is visible
    And graph edge from "kafka_security_events" to "kafka_auth" is visible
    When graph edge from "kafka_security_events" to "kafka_auth" is clicked with viewport focused on its middle
    Then graph edge from "kafka_security_events" to "kafka_auth" has both endpoints visible in the graph viewport
    When selector ".graph-search input" is filled with "d"
    Then graph item "iot_device_activity" is not highlighted by graph search
    When selector ".graph-search input" is filled with "device"
    Then graph item "mqtt_devices" is highlighted by graph search
    And graph item "iot_device_activity" is highlighted by graph search
    And graph item "device_activity_landing" is highlighted by graph search
    And graph search highlights exactly 3 graph items
    And graph search result "mqtt_devices" is visible in the graph viewport
    And graph search result "iot_device_activity" is visible in the graph viewport
    And graph search result "device_activity_landing" is visible in the graph viewport
    When selector ".graph-search-clear" is clicked
    Then selector ".graph-search input" has value ""
    And graph search highlights exactly 0 graph items
    And graph item "mqtt_devices" is not highlighted by graph search
    And graph item "iot_device_activity" is not highlighted by graph search
    And graph item "device_activity_landing" is not highlighted by graph search
    And graph item "connect_without_authorization" has graph width at least 176 pixels
    And graph item "connection_distance_alert_mapper" has graph width at least 176 pixels
    And graph item "iceberg_connected_sessions" has graph width at least 176 pixels
    And graph item "kafka_auth" does not overlap graph item "mqtt_devices"
    And graph item "mqtt_devices" does not overlap graph item "nats_edge"
    And graph edge from "kafka_auth" to "auth_server_activity" starts horizontally
    And graph edge from "mqtt_devices" to "iot_device_activity" starts horizontally
    And graph edge from "nats_edge" to "edge_server_activity" starts horizontally
    And graph edge from "mqtt_devices" to "iot_device_activity" does not intersect graph edge from "nats_edge" to "edge_server_activity"
    And graph edge from "device_activity_landing" to "connection_distance_alert_mapper" has source plug at least 40 pixels
    And graph edge from "device_activity_landing" to "connection_distance_alert_mapper" has target plug at least 60 pixels
    And graph edge from "device_activity_landing" to "connection_distance_alert_mapper" has at most 2 rounded turns
    And graph edge from "device_activity_landing" to "location_distance_alert_mapper" has source plug at least 40 pixels
    And graph edge from "device_activity_landing" to "location_distance_alert_mapper" has target plug at least 60 pixels
    And graph edge from "device_activity_landing" to "location_distance_alert_mapper" has at most 2 rounded turns
    And graph edge from "device_activity_landing" to "connection_distance_alert_mapper" does not share horizontal lane with graph edge from "device_activity_landing" to "location_distance_alert_mapper"

  Scenario: Web console keeps parametrizer groups aligned after adding an ingestor live
    Given a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA telemetry ( site STRING, value STRING );
      CREATE WIRE JSON SCHEMA telemetry_wire MODE STRICT ( site string, value string );
      CREATE WIRE JSON CODEC telemetry_codec FROM WIRE SCHEMA telemetry_wire TO SCHEMA telemetry;
      CREATE IF NOT EXISTS SCHEMA site_branch ( site STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_primary_telemetry SCHEMA site_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY telemetry_by_site SCHEMA telemetry PARAMETRIZED BY by_primary_telemetry;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT primary_telemetry_endpoint ON edge PATH '/primary';
      CREATE HTTP ENDPOINT INGESTOR primary_telemetry FROM primary_telemetry_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING telemetry_codec TO telemetry_by_site INHERIT ALL PARAMETRIZED BY by_primary_telemetry SET site = message.site FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "primary_telemetry"
    And selector ".graph-parametrizer-label" contains "by_primary_telemetry"
    And selector ".graph-parametrizer-label" contains "0 br"
    And selector ".graph-parametrizer-label" contains "(site)"
    When these Plexus commands are executed on the leader node
      """
      CREATE HTTP ENDPOINT backup_telemetry_endpoint ON edge PATH '/backup';
      CREATE HTTP ENDPOINT INGESTOR backup_telemetry FROM backup_telemetry_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING telemetry_codec TO telemetry_by_site INHERIT ALL PARAMETRIZED BY by_primary_telemetry SET site = message.site FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Then selector ".graph-hit-layer" contains "backup_telemetry"
    Then node "{{leader}}" eventually accepts http traffic for host "api.example.com" path "/primary"
      """
      { "site": "iad-1", "value": "71" }
      """
    And node "{{leader}}" eventually accepts http traffic for host "api.example.com" path "/backup"
      """
      { "site": "sfo-1", "value": "68" }
      """
    Then selector ".graph-parametrizer-label" contains "2 br"
    When selector ".graph-parametrizer-label" is clicked
    Then selector ".parametrizer-dialog" contains "site_branch"
    And selector ".parametrizer-dialog" contains "active branches"
    And selector ".parametrizer-dialog" contains "2"

  Scenario: Web console renders a deduplicator between two relays
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( value STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( value string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE IF NOT EXISTS SCHEMA value_branch ( value STRING );
      CREATE IF NOT EXISTS SCHEMA value_branch ( value STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_ingest_events SCHEMA value_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_events SCHEMA event PARAMETRIZED BY by_ingest_events;
      CREATE RELAY deduped_events SCHEMA event PARAMETRIZED BY by_ingest_events;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT raw_events_endpoint ON edge PATH '/raw';
      CREATE HTTP ENDPOINT INGESTOR ingest_events FROM raw_events_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TO raw_events INHERIT ALL PARAMETRIZED BY by_ingest_events SET value = message.value FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE DEDUPLICATOR dedup_events FROM raw_events DEDUPLICATE ON SCHEMA event INHERIT ALL MAX TIME 10m PARAMETRIZED BY by_ingest_events TO deduped_events INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "raw_events"
    And selector ".relay-hit" contains "raw_events"
    And selector ".node-hit[data-label='raw_events']" does not exist
    And selector ".graph-hit-layer" contains "dedup_events"
    And selector ".graph-hit-layer" contains "deduped_events"
    And selector ".relay-hit" contains "deduped_events"
    And selector ".node-hit[data-label='deduped_events']" does not exist
    And selector ".graph-hit-layer" contains "raw_events_endpoint"

  Scenario: Web console renders a WASM processor between two relays
    Given a 1 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE wasm_filter;
      UPLOAD RESOURCE wasm_filter VERSION '{{wasm_processor}}';
      CREATE SCHEMA event ( value STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( value string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY raw_events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY filtered_events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT raw_events_endpoint ON edge PATH '/raw';
      CREATE HTTP ENDPOINT INGESTOR ingest_events FROM raw_events_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TO raw_events INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE WASM PROCESSOR filter_events FROM raw_events USING RESOURCE wasm_filter VERSION 1 FILE 'processors/filter_even.wasm' MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO filtered_events SET value = value;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "filter_events"
    And selector ".node-hit" contains "filter_events"
    And selector ".relay-hit" does not contain "filter_events"
    And graph edge from "raw_events" to "filter_events" is visible
    And graph edge from "filter_events" to "filtered_events" is visible
    When selector ".node-hit:has-text('filter_events')" is clicked
    Then selector ".graph-action-menu" contains "WASM PROCESSOR"
    When selector ".graph-action-menu button:has-text('DESCRIBE')" is clicked
    Then selector ".terminal" contains "DESCRIBE WASM PROCESSOR filter_events;"
    And selector ".terminal" contains "wasm processor: filter_events"

  Scenario: Web console renders parametrizer groups across a reingestor
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer
      );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
      CREATE IF NOT EXISTS PARAMETRIZER by_reingestor_metrics_source SCHEMA tenant_user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_reingestor_metrics_source;
      CREATE RELAY validated_notifications SCHEMA notification PARAMETRIZED BY by_reingestor_metrics_source;
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_reingestor_metrics_node SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_notifications SCHEMA notification PARAMETRIZED BY by_reingestor_metrics_node;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reingestor_metrics_ingress ON edge PATH '/reingestor-metrics';
      CREATE HTTP ENDPOINT INGESTOR reingestor_metrics_ingestor
        FROM reingestor_metrics_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_reingestor_metrics_source
        SET tenant = message.tenant, user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE DEDUPLICATOR notification_forwarder FROM notifications
        DEDUPLICATE ON SCHEMA notification INHERIT ALL
        MAX TIME 10m
        PARAMETRIZED BY by_reingestor_metrics_source
        TO validated_notifications
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE REINGESTOR reingestor_metrics_node FROM validated_notifications
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_reingestor_metrics_node
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "reingestor_metrics_ingestor"
    And selector ".graph-hit-layer" contains "notification_forwarder"
    And selector ".graph-hit-layer" contains "reingestor_metrics_node"
    And selector ".graph-hit-layer" contains "tenant_notifications"
    And selector ".graph-parametrizer-label-layer" contains "by_reingestor_metrics_source"
    And selector ".graph-parametrizer-label-layer" contains "by_reingestor_metrics_node"
    And parametrizer group "by_reingestor_metrics_source" body overlaps graph item "notification_forwarder"
    And parametrizer group "by_reingestor_metrics_source" body does not overlap graph item "reingestor_metrics_ingestor"
    And parametrizer group "by_reingestor_metrics_source" body does not overlap graph item "reingestor_metrics_node"
    And parametrizer group "by_reingestor_metrics_node" body does not overlap graph item "reingestor_metrics_node"

  Scenario: Web console routes shared emitter client edges around downstream parametrizer groups
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA telemetry (
        site STRING,
        device_id STRING,
        battery_pct F64,
        value F64,
        warn_high F64
      );
      CREATE WIRE JSON SCHEMA telemetry_wire MODE STRICT (
        site string,
        device_id string,
        battery_pct number,
        value number,
        warn_high number
      );
      CREATE WIRE JSON CODEC telemetry_codec FROM WIRE SCHEMA telemetry_wire TO SCHEMA telemetry;
      CREATE IF NOT EXISTS SCHEMA site_branch ( site STRING );
      CREATE IF NOT EXISTS SCHEMA device_branch ( device_id STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_http_telemetry SCHEMA site_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY telemetry_by_site SCHEMA telemetry PARAMETRIZED BY by_http_telemetry;
      CREATE RELAY battery_alerts SCHEMA telemetry PARAMETRIZED BY by_http_telemetry;
      CREATE RELAY telemetry_clean SCHEMA telemetry PARAMETRIZED BY by_http_telemetry;
      CREATE IF NOT EXISTS PARAMETRIZER by_device_repartition SCHEMA device_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY telemetry_by_device SCHEMA telemetry PARAMETRIZED BY by_device_repartition;
      CREATE RELAY maintenance_alerts SCHEMA telemetry PARAMETRIZED BY by_device_repartition;
      CREATE RELAY normal_telemetry SCHEMA telemetry PARAMETRIZED BY by_device_repartition;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT telemetry_ingress ON edge PATH '/telemetry';
      CREATE REDIS CLIENT redis_alerts POOL SIZE MIN 1 MAX 4 CONFIG { addr = 'redis://127.0.0.1:6379/' }; CREATE HTTP ENDPOINT INGESTOR http_telemetry
        FROM telemetry_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING telemetry_codec
        TO telemetry_by_site
        INHERIT ALL
        PARAMETRIZED BY by_http_telemetry
        SET site = message.site
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE IF NOT EXISTS SCHEMA quality_gate_key (site STRING, device_id STRING);
      CREATE DEDUPLICATOR quality_gate FROM telemetry_by_site
        DEDUPLICATE ON SCHEMA quality_gate_key INHERIT site, device_id
        MAX TIME 10m
        PARAMETRIZED BY by_http_telemetry
        TO battery_alerts
        INHERIT ALL
        WHERE battery_pct < 15.0
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        TO telemetry_clean
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB; CREATE REINGESTOR device_repartition FROM telemetry_clean
        TO telemetry_by_device
        INHERIT ALL
        PARAMETRIZED BY by_device_repartition
        SET device_id = message.device_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE IF NOT EXISTS SCHEMA anomaly_splitter_key (device_id STRING);
      CREATE DEDUPLICATOR anomaly_splitter FROM telemetry_by_device
        DEDUPLICATE ON SCHEMA anomaly_splitter_key INHERIT device_id
        MAX TIME 10m
        PARAMETRIZED BY by_device_repartition
        TO maintenance_alerts
        INHERIT ALL
        WHERE value >= warn_high
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        TO normal_telemetry
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE REDIS PUBSUB EMITTER redis_battery_alerts FROM battery_alerts TO redis_alerts CHANNEL 'battery_alerts' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING telemetry_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE REDIS PUBSUB EMITTER redis_maintenance_alerts FROM maintenance_alerts TO redis_alerts CHANNEL 'maintenance_alerts' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING telemetry_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".graph-hit-layer" contains "redis_battery_alerts"
    And selector ".graph-hit-layer" contains "redis_maintenance_alerts"
    And selector ".graph-hit-layer" contains "redis_alerts"
    And graph edge from "quality_gate" to "battery_alerts" starts horizontally
    And graph edge from "quality_gate" to "battery_alerts" ends horizontally
    And graph edge from "anomaly_splitter" to "maintenance_alerts" starts horizontally
    And graph edge from "anomaly_splitter" to "maintenance_alerts" ends horizontally
    And graph edge from "telemetry_clean" to "device_repartition" does not intersect graph edge from "battery_alerts" to "redis_battery_alerts"
    And graph edge from "redis_battery_alerts" to "redis_alerts" is visible
    And graph edge from "redis_battery_alerts" to "redis_alerts" starts horizontally
    And graph edge from "redis_battery_alerts" to "redis_alerts" ends horizontally
    And graph edge from "redis_battery_alerts" to "redis_alerts" does not intersect parametrizer group "by_device_repartition" body
    And graph edge from "redis_battery_alerts" to "redis_alerts" does not intersect graph item "redis_maintenance_alerts"

  @relay_buffer_statistics
  Scenario: Web console exposes relay buffer distribution
    Given a 1 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (
        user_id I64
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
      CREATE IF NOT EXISTS PARAMETRIZER by_relay_buffer_source SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_relay_buffer_source CAPACITY 3;
      CREATE RELAY forwarded_notifications SCHEMA notification PARAMETRIZED BY by_relay_buffer_source;
      CREATE VHOST edge http-{{test_id}}-buffer.example.com;
      CREATE HTTP ENDPOINT relay_buffer_ingress ON edge PATH '/relay-buffer'; CREATE HTTP ENDPOINT INGESTOR relay_buffer_ingestor
        FROM relay_buffer_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_relay_buffer_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE DEDUPLICATOR relay_buffer_forwarder FROM notifications
        DEDUPLICATE ON SCHEMA notification INHERIT ALL
        MAX TIME 10m
        PARAMETRIZED BY by_relay_buffer_source
        TO forwarded_notifications
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION notifications_subscription TO notifications WHERE user_id = 42;
      START;
      """
    And http payload is posted to host "http-{{test_id}}-buffer.example.com" path "/relay-buffer"
      """
      {"user_id":42}
      """
    And the web console is opened on the leader node
    Then selector ".graph-hit-layer" contains "relay_buffer_ingress"
    And graph edge from "relay_buffer_ingress" to "relay_buffer_ingestor" is visible
    And graph edge from "relay_buffer_ingress" to "relay_buffer_ingestor" has traffic statistics
      """
      messages_total>=1
      bytes_total>=1
      batches_total=0
      """
    And graph edge from "relay_buffer_ingestor" to "notifications" has traffic statistics
      """
      messages_total>=1
      bytes_total>=1
      batches_total>=1
      """
    When graph topology render count observation starts
    And http payload is posted to host "http-{{test_id}}-buffer.example.com" path "/relay-buffer"
      """
      {"user_id":42}
      """
    Then graph edge from "relay_buffer_ingestor" to "notifications" has traffic statistics
      """
      messages_total>=2
      bytes_total>=1
      batches_total>=2
      """
    And graph topology render count does not change during observed traffic
    And graph relay item "notifications" has buffer statistics
      """
      capacity=3
      p50>=0
      p90>=0
      p99>=0
      """

  # acme's reader is stuck, so its source waits at the relay both keys share, while globex's records
  # go on. The relay's card says how many senders wait, next to waiting times that look healthy.
  @relay_wait_statistics
  Scenario: Web console shows the senders that wait for a relay and how long they waited
    Given HTTP receiver "acme" is running
    And HTTP receiver "acme" answers unscripted requests with "hold response until released"
    And HTTP receiver "globex" is running
    And HTTP receiver "globex" answers unscripted requests with "respond 200"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY acme_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY globex_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR acme_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 64 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR globex_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION split FROM orders PARAMETRIZED BY by_tenant
        TO acme_orders INHERIT ALL WHERE input.tenant = 'acme' FLUSH IMMEDIATE
        TO globex_orders INHERIT ALL WHERE input.tenant = 'globex' FLUSH IMMEDIATE;
      CREATE HTTP CLIENT acme_api CONFIG { endpoint = '{{http_receiver.acme}}', timeout_ms = 600000 };
      CREATE HTTP CLIENT globex_api CONFIG { endpoint = '{{http_receiver.globex}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER acme_out FROM acme_orders ATTACHED
        TO acme_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER globex_out FROM globex_orders ATTACHED
        TO globex_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    And client "app" is connected to node "node-1"
    When client "app" opens producer "acme" on ingestor "acme_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 32 batches and "1MiB"
    And client "app" opens producer "globex" on ingestor "globex_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "acme" submits 32 batches of tenant "acme" with 16-byte ids at once as "acme"
    And producer "globex" submits 12 batches of tenant "globex" with 16-byte ids as "globex"
    Then every batch of "globex" completes
    And HTTP receiver "acme" eventually receives no further request for "2s"
    When the web console is opened on the leader node
    Then graph relay item "orders" has sender wait statistics
      """
      waiting_senders=1
      p50=0
      """
    And selector ".relay-hit[data-label='orders'] .relay-waiting" contains "1"
    And graph relay item "globex_orders" has sender wait statistics
      """
      waiting_senders=0
      p99=0
      """
    When HTTP receiver "acme" releases its held responses with "respond 200"
    Then every batch of "acme" completes
    And graph relay item "orders" has sender wait statistics
      """
      waiting_senders=0
      """
    And graph relay item "acme_orders" has sender wait statistics
      """
      waiting_senders=0
      p99>=1
      """

  Scenario: Web console relayouts existing graph items after incremental snapshots
    Given a 3 node nervix cluster is started
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA txn ( value STRING );
      CREATE WIRE JSON SCHEMA txn_wire MODE STRICT ( value string );
      CREATE WIRE JSON CODEC txn_codec FROM WIRE SCHEMA txn_wire TO SCHEMA txn;
      CREATE IF NOT EXISTS SCHEMA value_branch ( value STRING );
      CREATE IF NOT EXISTS SCHEMA value_branch ( value STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_source_txns SCHEMA value_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY ss1 SCHEMA txn PARAMETRIZED BY by_source_txns;
      CREATE RELAY ss2 SCHEMA txn PARAMETRIZED BY by_source_txns;
      CREATE VHOST edge api.example.com;
      CREATE HTTP ENDPOINT source_txns_endpoint ON edge PATH '/source';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns FROM source_txns_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING txn_codec TO ss1 INHERIT ALL PARAMETRIZED BY by_source_txns SET value = message.value FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON SCHEMA txn INHERIT ALL MAX TIME 10m PARAMETRIZED BY by_source_txns TO ss2 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    Then selector ".graph-hit-layer" contains "ingestor_txns"
    And selector ".graph-hit-layer" contains "dedup_txns"
    When these Plexus commands are executed on the leader node
      """
      CREATE IF NOT EXISTS SCHEMA value_branch ( value STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_state_txns_ingestor SCHEMA value_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY state_txns SCHEMA txn PARAMETRIZED BY by_state_txns_ingestor WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY rr1 SCHEMA txn PARAMETRIZED BY by_state_txns_ingestor;
      CREATE HTTP ENDPOINT state_txns_endpoint ON edge PATH '/state';
      CREATE HTTP ENDPOINT INGESTOR state_txns_ingestor FROM state_txns_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING txn_codec TO state_txns INHERIT ALL PARAMETRIZED BY by_state_txns_ingestor SET value = message.value FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE REINGESTOR fwd FROM ss2 TO rr1 INHERIT ALL PARAMETRIZED BY by_state_txns_ingestor SET value = message.value FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    Then selector ".graph-hit-layer" contains "state_txns_ingestor"
    And selector ".graph-hit-layer" contains "state_txns"
    And selector ".graph-hit-layer" contains "fwd"
    And selector ".graph-hit-layer" contains "ss1"
    And selector ".relay-hit" contains "ss1"
    And selector ".node-hit" does not contain "ss1"
    And selector ".graph-hit-layer" contains "ss2"
    And selector ".relay-hit" contains "ss2"
    And selector ".node-hit" does not contain "ss2"
    And selector ".graph-hit-layer" contains "rr1"
    And selector ".relay-hit" contains "rr1"
    And selector ".node-hit" does not contain "rr1"
    And selector ".graph-hit-layer" contains "source_txns_endpoint"
    And selector ".graph-hit-layer" contains "state_txns_endpoint"
    And selector ".graph-hit-layer" contains "ENDPOINT"
    And graph item "ingestor_txns" does not overlap graph item "state_txns_ingestor"
    And graph item "ss1" does not overlap graph item "state_txns"
    And graph item "fwd" does not overlap graph item "rr1"
    And graph edge from "fwd" to "rr1" is visible
