Feature: Web console visual ingestor creation

  @visual_ingestor_endpoint
  Scenario Outline: A visually created endpoint ingestor delivers to its selected relay
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA visual_ingest_event (message STRING);
      CREATE WIRE JSON SCHEMA visual_ingest_wire MODE STRICT (message string);
      CREATE WIRE JSON CODEC visual_ingest_codec FROM WIRE SCHEMA visual_ingest_wire TO SCHEMA visual_ingest_event;
      CREATE RELAY visual_ingest_relay SCHEMA visual_ingest_event UNPARAMETRIZED;
      CREATE VHOST visual_ingest_host ingest-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT visual_ingest_endpoint ON visual_ingest_host PATH '/visual-ingest';
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='ingestor']" is clicked
    And selector ".create-name" is filled with "visual_ingest_ingestor"
    And selector ".create-ingestor-source [data-source='http-endpoint']" is clicked
    And selector ".create-ingestor-source-ref .create-choice-search" is filled with "visual_ingest_endpoint"
    Then selector ".create-ingestor-source-ref [data-value='visual_ingest_endpoint']" exists
    When selector ".create-ingestor-source-ref [data-value='visual_ingest_endpoint']" is clicked
    Then selector ".create-ingestor-quiesce [data-quiesce='buffer-respond-after-resume']:enabled" exists
    When selector ".create-ingestor-quiesce [data-quiesce='buffer-respond-immediate']" is clicked
    And selector ".create-ingestor-buffer-size" is filled with "1MiB"
    And selector ".create-ingestor-codec .create-choice-search" is filled with "visual_ingest_codec"
    Then selector ".create-ingestor-codec [data-value='visual_ingest_codec']" exists
    When selector ".create-ingestor-codec [data-value='visual_ingest_codec']" is clicked
    And selector ".create-ingestor-timestamp [data-timestamp='now']" is clicked
    And selector ".create-ingestor-route .create-ingestor-parametrization [data-parametrization='unparametrized']" is clicked
    And selector ".create-ingestor-route .create-ingestor-relay .create-choice-search" is filled with "visual_ingest_relay"
    Then selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_ingest_relay']" exists
    When selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_ingest_relay']" is clicked
    And selector ".create-ingestor-route .create-ingestor-inherit [data-inherit='all']" is clicked
    And selector ".create-ingestor-route .create-ingestor-flush [data-flush='immediate']" is clicked
    Then selector ".create-preview" contains "CREATE HTTP ENDPOINT INGESTOR visual_ingest_ingestor FROM visual_ingest_endpoint"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION visual_ingest_subscription TO visual_ingest_relay;
      START;
      """
    And http payload is posted to host "ingest-{{test_id}}.example.com" path "/visual-ingest"
      """
      {"message":"created visually"}
      """
    Then within "5s" the relay subscription receives payloads containing all fragments
      """
      "message":"created visually"
      """
    When selector ".node-hit[data-label='visual_ingest_ingestor']" is clicked
    And selector ".graph-action-menu [data-action='change-pause-settings']" is clicked
    Then selector ".endpoint-pause-ingestor" contains "visual_ingest_ingestor"
    And selector ".create-ingestor-quiesce [data-quiesce='buffer-respond-immediate'].active" exists
    And selector ".create-ingestor-buffer-size" has value "1MiB"
    When selector ".create-ingestor-quiesce [data-quiesce='buffer-respond-after-resume']" is clicked
    Then selector ".create-preview" contains "SET QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "ALTER HTTP ENDPOINT INGESTOR visual_ingest_ingestor SET QUIESCE BUFFER MAX SIZE 2MiB "
    Then selector ".suggestions" contains "RESPOND IMMEDIATE"
    And selector ".suggestions" contains "RESPOND AFTER RESUME"
    When selector ".prompt-row input" is filled with "ALTER HTTP ENDPOINT INGESTOR visual_ingest_ingestor SET QUIESCE BUFFER MAX SIZE 2MiB RESPOND IMMEDIATE;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "altered ingestor 'visual_ingest_ingestor' in domain '{{domain}}'" exactly 2 times
    When selector ".node-hit[data-label='visual_ingest_ingestor']" is clicked
    And selector ".graph-action-menu [data-action='change-pause-settings']" is clicked
    Then selector ".create-ingestor-quiesce [data-quiesce='buffer-respond-immediate'].active" exists
    And selector ".create-ingestor-buffer-size" has value "2MiB"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @visual_ingestor_incomplete
  Scenario: An incomplete ingestor stays editable and reports the missing source
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='ingestor']" is clicked
    And selector ".create-name" is filled with "incomplete_source"
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "ingestor entity type"
    And selector ".create-name" has value "incomplete_source"
    When selector ".create-ingestor-source [data-source='http-endpoint']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "ingestor client or endpoint"

  @visual_ingestor_scope
  Scenario: Changing the ingestor draft domain invalidates its selected source and codec
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UNPACED DOMAIN {{domain}}_other;
      CREATE SCHEMA visual_scope_event (message STRING);
      CREATE WIRE JSON SCHEMA visual_scope_wire MODE STRICT (message string);
      CREATE WIRE JSON CODEC visual_scope_codec FROM WIRE SCHEMA visual_scope_wire TO SCHEMA visual_scope_event;
      CREATE VHOST visual_scope_host scope-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT visual_scope_endpoint ON visual_scope_host PATH '/scope';
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='ingestor']" is clicked
    And selector ".create-name" is filled with "scoped_source"
    And selector ".create-ingestor-source [data-source='http-endpoint']" is clicked
    And selector ".create-ingestor-source-ref .create-choice-search" is filled with "visual_scope_endpoint"
    Then selector ".create-ingestor-source-ref [data-value='visual_scope_endpoint']" exists
    When selector ".create-ingestor-source-ref [data-value='visual_scope_endpoint']" is clicked
    And selector ".create-ingestor-codec .create-choice-search" is filled with "visual_scope_codec"
    Then selector ".create-ingestor-codec [data-value='visual_scope_codec']" exists
    When selector ".create-ingestor-codec [data-value='visual_scope_codec']" is clicked
    And selector ".create-close" is clicked
    And selector ".domain-select" is clicked
    And selector ".domain-menu [data-domain='{{domain}}_other']" is clicked
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='ingestor']" is clicked
    Then selector ".create-scope" contains "{{domain}}"
    And selector ".create-scope-change" exists
    When selector ".create-scope-change" is clicked
    Then selector ".create-scope" contains "{{domain}}_other"
    And selector ".create-reference-invalid" exists
    When selector ".create-submit" is clicked
    Then selector ".create-validation" contains "changed context"

  @visual_ingestor_transaction
  Scenario: An ingestor selects a codec staged earlier in its transaction
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA visual_tx_event (message STRING);
      CREATE WIRE JSON SCHEMA visual_tx_wire MODE STRICT (message string);
      CREATE RELAY staged_ingest_relay SCHEMA visual_tx_event UNPARAMETRIZED;
      CREATE VHOST visual_tx_host tx-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT visual_tx_endpoint ON visual_tx_host PATH '/tx';
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "CREATE WIRE JSON CODEC staged_ingest_codec FROM WIRE SCHEMA visual_tx_wire TO SCHEMA visual_tx_event;"
    And selector ".prompt-row input" is pressed with "Enter"
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='ingestor']" is clicked
    And selector ".create-name" is filled with "visual_tx_ingestor"
    And selector ".create-ingestor-source [data-source='http-endpoint']" is clicked
    And selector ".create-ingestor-source-ref .create-choice-search" is filled with "visual_tx_endpoint"
    Then selector ".create-ingestor-source-ref [data-value='visual_tx_endpoint']" exists
    When selector ".create-ingestor-source-ref [data-value='visual_tx_endpoint']" is clicked
    And selector ".create-ingestor-quiesce [data-quiesce='buffer-respond-immediate']" is clicked
    And selector ".create-ingestor-buffer-size" is filled with "1MiB"
    And selector ".create-ingestor-codec .create-choice-search" is filled with "staged_ingest_codec"
    Then selector ".create-ingestor-codec [data-value='staged_ingest_codec']" exists
    When selector ".create-ingestor-codec [data-value='staged_ingest_codec']" is clicked
    And selector ".create-ingestor-timestamp [data-timestamp='now']" is clicked
    And selector ".create-ingestor-route .create-ingestor-parametrization [data-parametrization='unparametrized']" is clicked
    And selector ".create-ingestor-route .create-ingestor-relay .create-choice-search" is filled with "staged_ingest_relay"
    Then selector ".create-ingestor-route .create-ingestor-relay [data-value='staged_ingest_relay']" exists
    When selector ".create-ingestor-route .create-ingestor-relay [data-value='staged_ingest_relay']" is clicked
    And selector ".create-ingestor-route .create-ingestor-inherit [data-inherit='all']" is clicked
    And selector ".create-ingestor-route .create-ingestor-flush [data-flush='immediate']" is clicked
    Then selector ".create-preview" contains "CREATE HTTP ENDPOINT INGESTOR visual_tx_ingestor FROM visual_tx_endpoint"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Queued in transaction"
    And selector ".create-status" contains "position 2"
    When selector ".create-close" is clicked
    And selector ".transaction-indicator" is clicked
    Then selector ".transaction-inspector .inspector-summary" contains "2 accepted"
    And selector ".transaction-inspector .inspector-summary" contains "COMPLETE"
    When selector ".transaction-inspector button[aria-label='Close transaction inspector']" is clicked
    And selector ".prompt-row input" is filled with "COMMIT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".transaction-indicator" eventually disappears
    When selector ".prompt-row input" is filled with "SHOW CREATE INGESTOR visual_tx_ingestor;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE HTTP ENDPOINT INGESTOR visual_tx_ingestor"

  @visual_ingestor_reconnect
  Scenario: An ingestor draft submits after the console follows a new leader
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA visual_reconnect_event (message STRING);
      CREATE WIRE JSON SCHEMA visual_reconnect_wire MODE STRICT (message string);
      CREATE WIRE JSON CODEC visual_reconnect_codec FROM WIRE SCHEMA visual_reconnect_wire TO SCHEMA visual_reconnect_event;
      CREATE RELAY visual_reconnect_relay SCHEMA visual_reconnect_event UNPARAMETRIZED;
      CREATE VHOST visual_reconnect_host reconnect-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT visual_reconnect_endpoint ON visual_reconnect_host PATH '/reconnect';
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}"
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='ingestor']" is clicked
    And selector ".create-name" is filled with "visual_reconnected_ingestor"
    And selector ".create-ingestor-source [data-source='http-endpoint']" is clicked
    And selector ".create-ingestor-source-ref .create-choice-search" is filled with "visual_reconnect_endpoint"
    Then selector ".create-ingestor-source-ref [data-value='visual_reconnect_endpoint']" exists
    When selector ".create-ingestor-source-ref [data-value='visual_reconnect_endpoint']" is clicked
    And selector ".create-ingestor-quiesce [data-quiesce='buffer-respond-immediate']" is clicked
    And selector ".create-ingestor-buffer-size" is filled with "1MiB"
    And selector ".create-ingestor-codec .create-choice-search" is filled with "visual_reconnect_codec"
    Then selector ".create-ingestor-codec [data-value='visual_reconnect_codec']" exists
    When selector ".create-ingestor-codec [data-value='visual_reconnect_codec']" is clicked
    And selector ".create-ingestor-timestamp [data-timestamp='now']" is clicked
    And selector ".create-ingestor-route .create-ingestor-parametrization [data-parametrization='unparametrized']" is clicked
    And selector ".create-ingestor-route .create-ingestor-relay .create-choice-search" is filled with "visual_reconnect_relay"
    Then selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_reconnect_relay']" exists
    When selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_reconnect_relay']" is clicked
    And selector ".create-ingestor-route .create-ingestor-inherit [data-inherit='all']" is clicked
    And selector ".create-ingestor-route .create-ingestor-flush [data-flush='immediate']" is clicked
    And leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then node "{{old_leader}}" eventually reports leader "{{new_leader}}"
    And selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".create-preview" contains "CREATE HTTP ENDPOINT INGESTOR visual_reconnected_ingestor"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE INGESTOR visual_reconnected_ingestor;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE HTTP ENDPOINT INGESTOR visual_reconnected_ingestor"

  @visual_ingestor_branch
  Scenario: A visual route parametrizes its rows and leaks one selected sensitive field explicitly
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA visual_branch_input (tenant STRING, secret STRING SENSITIVE);
      CREATE SCHEMA visual_branch_output (tenant STRING, secret STRING);
      CREATE SCHEMA visual_branch_key (tenant STRING);
      CREATE SCHEMA visual_branch_error (reason STRING OPTIONAL);
      CREATE PARAMETRIZER visual_branch SCHEMA visual_branch_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA visual_branch_wire MODE STRICT (tenant string, secret string);
      CREATE WIRE JSON CODEC visual_branch_codec FROM WIRE SCHEMA visual_branch_wire TO SCHEMA visual_branch_input;
      CREATE RELAY visual_branch_relay SCHEMA visual_branch_output PARAMETRIZED BY visual_branch;
      CREATE RELAY visual_branch_error_relay SCHEMA visual_branch_error UNPARAMETRIZED;
      CREATE VHOST visual_branch_host branch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT visual_branch_endpoint ON visual_branch_host PATH '/branch';
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='ingestor']" is clicked
    And selector ".create-name" is filled with "visual_branch_source"
    And selector ".create-ingestor-source [data-source='http-endpoint']" is clicked
    And selector ".create-ingestor-source-ref .create-choice-search" is filled with "visual_branch_endpoint"
    Then selector ".create-ingestor-source-ref [data-value='visual_branch_endpoint']" exists
    When selector ".create-ingestor-source-ref [data-value='visual_branch_endpoint']" is clicked
    And selector ".create-ingestor-quiesce [data-quiesce='buffer-respond-immediate']" is clicked
    And selector ".create-ingestor-buffer-size" is filled with "1MiB"
    And selector ".create-ingestor-codec .create-choice-search" is filled with "visual_branch_codec"
    Then selector ".create-ingestor-codec [data-value='visual_branch_codec']" exists
    When selector ".create-ingestor-codec [data-value='visual_branch_codec']" is clicked
    And selector ".create-ingestor-timestamp [data-timestamp='now']" is clicked
    And selector ".create-ingestor-route .create-ingestor-parametrization [data-parametrization='parametrized']" is clicked
    And selector ".create-ingestor-route .create-ingestor-parametrizer .create-choice-search" is filled with "visual_branch"
    Then selector ".create-ingestor-route .create-ingestor-parametrizer [data-value='visual_branch']" exists
    When selector ".create-ingestor-route .create-ingestor-parametrizer [data-value='visual_branch']" is clicked
    Then selector ".create-ingestor-branch-fields [data-value='tenant']" exists
    When selector ".create-ingestor-branch-fields [data-value='tenant']" is clicked
    And selector ".create-ingestor-key-assignments .create-ingestor-assignment-expression" is filled with "message.tenant"
    And selector ".create-ingestor-route .create-ingestor-relay .create-choice-search" is filled with "visual_branch_relay"
    Then selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_branch_relay']" exists
    When selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_branch_relay']" is clicked
    And selector ".create-ingestor-route .create-ingestor-inherit [data-inherit='fields']" is clicked
    Then selector ".create-ingestor-input-fields [data-value='tenant']" exists
    When selector ".create-ingestor-input-fields [data-value='tenant']" is clicked
    And selector ".create-ingestor-input-fields [data-value='secret']" is clicked
    And selector ".create-ingestor-inherited-field[data-field='secret'] .create-ingestor-leak" is clicked
    And selector ".create-ingestor-route .create-ingestor-flush [data-flush='immediate']" is clicked
    And selector ".create-error-arm-add" is clicked
    And selector ".create-error-arm-class" is set to option "ANY"
    And selector ".create-error-action-add-send" is clicked
    And selector ".create-error-relay .create-choice-search" is filled with "visual_branch_error_relay"
    Then selector ".create-error-relay [data-value='visual_branch_error_relay']" exists
    When selector ".create-error-relay [data-value='visual_branch_error_relay']" is clicked
    Then selector ".create-error-fields [data-value='reason']" exists
    When selector ".create-error-fields [data-value='reason']" is clicked
    And selector ".create-error-assignment-expression" is filled with "error.message"
    Then selector ".create-preview" contains "LEAK SENSITIVE"
    And selector ".create-preview" contains "ON ANY ERROR SEND TO visual_branch_error_relay"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION visual_branch_subscription TO visual_branch_relay;
      START;
      """
    And http payload is posted to host "branch-{{test_id}}.example.com" path "/branch"
      """
      {"tenant":"alpha","secret":"visible"}
      """
    Then within "5s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | payload={"secret":"visible","tenant":"alpha"}
      """

  @visual_ingestor_client
  Scenario Outline: A visually created HTTP client ingestor polls and delivers decoded records
    Given the HTTP mock server is running
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA visual_http_event (user_id I64, payload STRING);
      CREATE JAQ JSON CODEC visual_http_codec TO SCHEMA visual_http_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '{user_id, payload: "aligned"}';
      CREATE RELAY visual_http_relay SCHEMA visual_http_event UNPARAMETRIZED;
      CREATE HTTP CLIENT visual_http_client CONFIG {
        'endpoint' = '{{mock_http_addr}}/http/{{test_id}}',
        'timeout_ms' = 5000,
        'secret.visual_token' = 'Bearer visual-fixture-token',
        'idle_timeout_ms' = 5000
      };
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='ingestor']" is clicked
    And selector ".create-name" is filled with "visual_http_ingestor"
    And selector ".create-ingestor-source [data-source='http-request']" is clicked
    And selector ".create-ingestor-source-ref .create-choice-search" is filled with "visual_http_client"
    Then selector ".create-ingestor-source-ref [data-value='visual_http_client']" exists
    When selector ".create-ingestor-source-ref [data-value='visual_http_client']" is clicked
    And selector ".create-ingestor-method" is filled with "GET"
    And selector ".create-ingestor-request-headers-add" is clicked
    And selector ".create-ingestor-request-header-name" is filled with "x-nervix-poll"
    And selector ".create-ingestor-request-header-value" is filled with "visual"
    And selector ".create-ingestor-request-headers-add" is clicked
    And selector ".create-ingestor-request-headers > div:nth-of-type(2) .create-ingestor-request-header-name" is filled with "authorization"
    And selector ".create-ingestor-request-headers > div:nth-of-type(2) .create-ingestor-request-header-value" is filled with "secret.visual_token"
    And selector ".create-ingestor-request-headers > div:nth-of-type(2) .create-ingestor-request-header-secret" is clicked
    And selector ".create-ingestor-max-body-size" is filled with "1MiB"
    And selector ".create-ingestor-option [data-choice='WHERE JAQ']" is clicked
    Then selector ".create-ingestor-response-arms .create-response-body-format [data-format='JSON'].active" exists
    When selector ".create-ingestor-response-arms .create-response-arms-add" is clicked
    And selector ".create-ingestor-response-arms > div:nth-of-type(2) .create-response-arm-statuses" is filled with "503"
    And selector ".create-ingestor-response-arms > div:nth-of-type(2) .create-response-arm-matcher" is filled with ".busy"
    And selector ".create-ingestor-response-arms > div:nth-of-type(2) [data-outcome='RETRY']" is clicked
    And selector ".create-ingestor-every" is filled with "1s"
    And selector ".create-ingestor-quiesce [data-quiesce='suspend']" is clicked
    And selector ".create-ingestor-codec .create-choice-search" is filled with "visual_http_codec"
    Then selector ".create-ingestor-codec [data-value='visual_http_codec']" exists
    When selector ".create-ingestor-codec [data-value='visual_http_codec']" is clicked
    And selector ".create-ingestor-timestamp [data-timestamp='now']" is clicked
    And selector ".create-ingestor-route .create-ingestor-parametrization [data-parametrization='unparametrized']" is clicked
    And selector ".create-ingestor-route .create-ingestor-relay .create-choice-search" is filled with "visual_http_relay"
    Then selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_http_relay']" exists
    When selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_http_relay']" is clicked
    And selector ".create-ingestor-route .create-ingestor-inherit [data-inherit='all']" is clicked
    And selector ".create-ingestor-route .create-ingestor-flush [data-flush='immediate']" is clicked
    Then selector ".create-preview" contains "CREATE HTTP REQUEST INGESTOR visual_http_ingestor FROM visual_http_client METHOD 'GET'"
    And selector ".create-preview" contains "HEADERS { 'x-nervix-poll' = 'visual', 'authorization' = CLIENT SECRET 'secret.visual_token' } MAX BODY SIZE 1MiB RESPONSE FORMAT JSON ON RESPONSE 2xx OK ON RESPONSE 503 WHERE JAQ '.busy' RETRY ON RESPONSE ANY RETRY EVERY 1s"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION visual_http_subscription TO visual_http_relay;
      START;
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      {"payload":"aligned","user_id":42}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @visual_ingestor_pulsar
  Scenario Outline: A visually created Pulsar ingestor declares its creation position, type and rate limit and delivers
    Given Pulsar is running
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA visual_pulsar_event (user_id I64);
      CREATE WIRE JSON SCHEMA visual_pulsar_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC visual_pulsar_codec FROM WIRE SCHEMA visual_pulsar_wire TO SCHEMA visual_pulsar_event;
      CREATE RELAY visual_pulsar_relay SCHEMA visual_pulsar_event UNPARAMETRIZED;
      CREATE PULSAR CLIENT visual_pulsar_client CONFIG { 'addr' = '{{pulsar_addr}}', 'max_message_size' = 1048576 };
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='ingestor']" is clicked
    And selector ".create-name" is filled with "visual_pulsar_source"
    And selector ".create-ingestor-source [data-source='pulsar-topic']" is clicked
    And selector ".create-ingestor-source-ref .create-choice-search" is filled with "visual_pulsar_client"
    Then selector ".create-ingestor-source-ref [data-value='visual_pulsar_client']" exists
    When selector ".create-ingestor-source-ref [data-value='visual_pulsar_client']" is clicked
    And selector ".create-ingestor-topic" is filled with "visual_{{test_id}}"
    And selector ".create-ingestor-subscription" is filled with "visual_{{test_id}}"
    And selector ".create-ingestor-instances" is filled with "1"
    And selector ".create-ingestor-mode [data-mode='no-ack']" is clicked
    And selector ".create-ingestor-rate-limits-add" is clicked
    And selector ".create-ingestor-rate-limit-count" is filled with "100"
    And selector ".create-ingestor-rate-limit-period" is filled with "1s"
    And selector ".create-ingestor-quiesce [data-quiesce='suspend']" is clicked
    And selector ".create-ingestor-codec .create-choice-search" is filled with "visual_pulsar_codec"
    Then selector ".create-ingestor-codec [data-value='visual_pulsar_codec']" exists
    When selector ".create-ingestor-codec [data-value='visual_pulsar_codec']" is clicked
    And selector ".create-ingestor-timestamp [data-timestamp='now']" is clicked
    And selector ".create-ingestor-route .create-ingestor-parametrization [data-parametrization='unparametrized']" is clicked
    And selector ".create-ingestor-route .create-ingestor-relay .create-choice-search" is filled with "visual_pulsar_relay"
    Then selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_pulsar_relay']" exists
    When selector ".create-ingestor-route .create-ingestor-relay [data-value='visual_pulsar_relay']" is clicked
    And selector ".create-ingestor-route .create-ingestor-inherit [data-inherit='all']" is clicked
    And selector ".create-ingestor-route .create-ingestor-flush [data-flush='immediate']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "RATE LIMIT 1: enter a positive BURST count or byte size"
    When selector ".create-ingestor-rate-limit-burst" is filled with "100"
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "RATE LIMIT 1: choose PAUSE or SKIP"
    When selector ".create-ingestor-rate-limit-behavior [data-behavior='pause']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "owns the subscription"
    When selector ".create-ingestor-subscription-ownership [data-choice='OWNED BY INGESTOR START AT <start_position>']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "subscription's TYPE"
    When selector ".create-ingestor-subscription-type [data-choice='<type>']" is clicked
    Then selector ".create-preview" contains "SUBSCRIPTION 'visual_{{test_id}}' OWNED BY INGESTOR START AT <start_position> TYPE <type>"
    And selector ".create-preview" contains "MODE NO ACK RATE LIMIT 100 PER 1s BURST 100 PAUSE ON QUIESCE SUSPEND"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And these Plexus statements are executed on the leader node
      """
      CREATE SUBSCRIPTION visual_pulsar_subscription TO visual_pulsar_relay;
      START;
      """
    Then within "30s" Pulsar subscription "visual_{{test_id}}" of topic "visual_{{test_id}}" has 1 consumer
    When Pulsar message is published to topic "visual_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size | start_position | type       |
      | 1            | EARLIEST       | SHARED     |
      | 3            | EARLIEST       | EXCLUSIVE  |
      | 1            | LATEST         | KEY_SHARED |
      | 3            | LATEST         | FAILOVER   |
