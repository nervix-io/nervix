Feature: A ClickHouse emitter chooses what to do when it loses an insert's answer
  A successful insert settles all its rows. When a connection cuts a compressed insert before
  ClickHouse can answer, the emitter applies the declared action to the rows in that insert.

  @slots_8
  Scenario Outline: A broken ClickHouse insert applies ON LOST IN FLIGHT <action> to its rows
    Given ClickHouse is running
    And ClickHouse table "cut_insert_{{test_id}}" exists
    And a stallable endpoint "clickhouse_cut" stands in front of "clickhouse_addr"
    And a repeated text placeholder "cut_padding" of 500000 bytes is prepared
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (branch STRING, record STRING, padding STRING);
      CREATE SCHEMA event_branch (branch STRING);
      CREATE SCHEMA failed_event (
        record STRING, error_class STRING, operation STRING, external_code STRING OPTIONAL
      );
      CREATE JAQ JSON CODEC intake_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE PARAMETRIZER by_branch SCHEMA event_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_branch;
      CREATE RELAY failed_events SCHEMA failed_event PARAMETRIZED BY by_branch;
      CREATE VHOST edge clickhouse-loss-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE ACK MAX 8 ACK TIMEOUT 120s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING intake_codec
        TO events INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT clickhouse_out CONFIG {
        'addr' = '{{clickhouse_cut}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000'
      };
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE CLICKHOUSE TABLE EMITTER clickhouse_output FROM events ATTACHED
        TO clickhouse_out TABLE 'cut_insert_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT <action>
        VALUES {
          'clickhouse_user_id' = 1 AS U32, 'clickhouse_action' = input.record,
          'clickhouse_now' = input.padding
        }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET record = input.record, error_class = error.class, operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION failed_subscription TO failed_events;
      START;
      """
    And endpoint request "first" is posted on node "node-1" host "clickhouse-loss-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"alpha","record":"alpha-first","padding":""},
       {"branch":"beta","record":"beta-first","padding":""}]
      """
    Then endpoint request "first" answers HTTP 200 with "completed" cause "none"
    # The insert header is shorter than this cut. The padded row's compressed body is longer.
    Given the stallable endpoint "clickhouse_cut" cuts its connection after forwarding 1024 bytes
    When endpoint request "lost" is posted on node "node-1" host "clickhouse-loss-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"alpha","record":"alpha-lost","padding":"{{cut_padding}}"}]
      """
    Then the stallable endpoint "clickhouse_cut" eventually cuts a connection
    And endpoint request "lost" answers HTTP 200 with "completed" cause "none"
    When endpoint request "last" is posted on node "node-1" host "clickhouse-loss-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"beta","record":"beta-last","padding":""},
       {"branch":"alpha","record":"alpha-last","padding":""}]
      """
    Then endpoint request "last" answers HTTP 200 with "completed" cause "none"
    And within "30s" DESCRIBE EMITTER "clickhouse_output" on the leader node contains
      """
      action=<action_label> messages=1
      """
    And the ClickHouse table contains exactly the records "<records>"
    And the ClickHouse interruption routes exactly <errors> errors for "alpha-lost"

    Examples:
      | cluster_size | action           | action_label     | records                                                | errors |
      | 1            | RESEND           | resend           | alpha-first alpha-last alpha-lost beta-first beta-last | 0      |
      | 3            | RESEND           | resend           | alpha-first alpha-last alpha-lost beta-first beta-last | 0      |
      | 1            | ASSUME DELIVERED | assume_delivered | alpha-first alpha-last beta-first beta-last            | 0      |
      | 3            | ASSUME DELIVERED | assume_delivered | alpha-first alpha-last beta-first beta-last            | 0      |
      | 1            | FAIL             | fail             | alpha-first alpha-last beta-first beta-last            | 1      |
      | 3            | FAIL             | fail             | alpha-first alpha-last beta-first beta-last            | 1      |

  Scenario Outline: A ClickHouse emitter must choose what happens to an interrupted insert
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLICKHOUSE CLIENT clickhouse_out CONFIG { 'addr' = 'http://127.0.0.1:1', 'timeout_ms' = '100' };
      """
    When these Plexus commands fail
      """
      CREATE CLICKHOUSE TABLE EMITTER unsaid FROM events TO clickhouse_out TABLE 'events'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'value' = input.value }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    Then the last command error contains
      """
      must write ON LOST IN FLIGHT RESEND, ASSUME DELIVERED or FAIL
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
