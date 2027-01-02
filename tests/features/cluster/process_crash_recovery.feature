@shutdown_qualification
Feature: Real process crash recovery

  Scenario: SIGKILL restores interleaved incomplete window branches from durable snapshots
    Given Postgres is running
    And a nervix-server process is started with state snapshot interval "50ms"
    And Postgres table "process_window_{{test_id}}" exists
    And the server process is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA window_input (tenant STRING, value I64);
      CREATE SCHEMA window_output (tenant STRING, samples I64);
      CREATE WIRE JSON SCHEMA window_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC window_codec FROM WIRE SCHEMA window_wire TO SCHEMA window_input;
      CREATE SCHEMA window_tenant (tenant STRING);
      CREATE PARAMETRIZER by_window_tenant SCHEMA window_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY window_inputs SCHEMA window_input PARAMETRIZED BY by_window_tenant;
      CREATE RELAY window_outputs SCHEMA window_output PARAMETRIZED BY by_window_tenant;
      CREATE VHOST window_edge window-crash-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT window_ingress ON window_edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR window_ingestor
        FROM window_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING window_codec
        TO window_inputs INHERIT ALL PARAMETRIZED BY by_window_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR crash_window FROM window_inputs
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_window_tenant
        TO window_outputs
          SET tenant = FIRST(input.tenant), samples = COUNT(input.value);
      CREATE POSTGRES CLIENT crash_postgres
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          addr = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER window_output FROM window_outputs
        TO crash_postgres TABLE 'process_window_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.samples,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = input.tenant
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to the server process with host "window-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","value":10}
      """
    And http payload is posted to the server process with host "window-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":100}
      """
    Given client "before-crash" is connected to the server process
    Then within "60s" client "before-crash" sees window "crash_window" hold 2 rows
    When these Plexus commands are executed on the server process
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    When the server process receives SIGKILL
    Then the server process is terminated by SIGKILL within "10s" of the last signal
    When the server process is restarted from its existing database
    And the server process eventually accepts http payload with host "window-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","value":20}
      """
    And http payload is posted to the server process with host "window-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":200}
      """
    And http payload is posted to the server process with host "window-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","value":30}
      """
    And http payload is posted to the server process with host "window-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":300}
      """
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":3,"postgres_action":"acme"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":3,"postgres_action":"beta"}
      """
    And the Postgres table eventually contains exactly 2 rows
    When the server process receives SIGTERM
    Then the server process exits with status 0

  # The guest counts the batches of its branch and answers only the even-numbered ones. The third
  # message of each branch is on disk long before the crash, so the fourth one is answered only by a
  # branch that continues from it. Without a replica, the periodic write is all a crash leaves.
  Scenario: SIGKILL continues each WASM branch from its last periodic write
    Given Postgres is running
    And a nervix-server process is started with state snapshot interval "50ms"
    And a state-counting WASM processor fixture resource directory "wasm_processor" exists
    And Postgres table "process_guest_{{test_id}}" exists
    When these Plexus commands are executed on the server process
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE counting_guest;
      UPLOAD RESOURCE counting_guest VERSION '{{wasm_processor}}';
      CREATE SCHEMA counted_input_event ( tenant STRING, sequence I64 );
      CREATE SCHEMA counted_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA counted_input_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC counted_input_codec FROM WIRE SCHEMA counted_input_wire TO SCHEMA counted_input_event;
      CREATE SCHEMA counted_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_counted_tenant SCHEMA counted_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY counted_input_events SCHEMA counted_input_event PARAMETRIZED BY by_counted_tenant;
      CREATE RELAY counted_events SCHEMA counted_output_event PARAMETRIZED BY by_counted_tenant;
      CREATE VHOST counted_edge guest-crash-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT counted_ingress ON counted_edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR counted_source
        FROM counted_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING counted_input_codec
        TO counted_input_events INHERIT ALL PARAMETRIZED BY by_counted_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR counting_guest FROM counted_input_events
        USING RESOURCE counting_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_counted_tenant
        TO counted_events
        SET tenant = branch.tenant,
            note = coalesce(note, "even");
      CREATE POSTGRES CLIENT counted_postgres
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          addr = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER counted_output FROM counted_events
        TO counted_postgres TABLE 'process_guest_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = 1,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = concat(input.tenant, ':', input.note)
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to the server process with host "guest-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to the server process with host "guest-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Given client "before-crash" is connected to the server process
    Then within "30s" client "before-crash" sees wasm_processor "counting_guest" section "counters" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"count":1}}
      {"branch":{"tenant":"beta"},"fields":{"count":1}}
      """
    When http payload is posted to the server process with host "guest-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to the server process with host "guest-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":1,"postgres_action":"alpha:even"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":1,"postgres_action":"beta:even"}
      """
    When http payload is posted to the server process with host "guest-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to the server process with host "guest-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    And physical time passes for "3s"
    And the server process receives SIGKILL
    Then the server process is terminated by SIGKILL within "10s" of the last signal
    When the server process is restarted from its existing database
    And the server process eventually accepts http payload with host "guest-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    And http payload is posted to the server process with host "guest-crash-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    Then the Postgres table eventually contains exactly 4 rows
    When the server process receives SIGTERM
    Then the server process exits with status 0

  Scenario: SIGKILL restores every open window of a window processor that restarts beside other processors
    Given Postgres is running
    And a nervix-server process is started with state snapshot interval "50ms"
    And Postgres table "process_open_windows_{{test_id}}" exists
    And the server process is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE SCHEMA reading_window (tenant STRING, samples I64, total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA reading_tenant (tenant STRING);
      CREATE PARAMETRIZER by_reading_tenant SCHEMA reading_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_reading_tenant;
      CREATE RELAY reading_windows SCHEMA reading_window PARAMETRIZED BY by_reading_tenant;
      CREATE RELAY unique_readings SCHEMA reading PARAMETRIZED BY by_reading_tenant;
      CREATE RELAY copied_readings SCHEMA reading PARAMETRIZED BY by_reading_tenant;
      CREATE VHOST reading_edge readings-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON reading_edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_reading_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR aggregate_readings FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_reading_tenant
        TO reading_windows
          SET tenant = FIRST(input.tenant), samples = COUNT(input.value), total = SUM(input.value);
      CREATE JUNCTION copy_reading FROM readings PARAMETRIZED BY by_reading_tenant
        TO copied_readings INHERIT ALL FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_reading_key (value I64);
      CREATE DEDUPLICATOR unique_reading FROM readings
        DEDUPLICATE ON SCHEMA unique_reading_key INHERIT value
        MAX TIME 10m
        PARAMETRIZED BY by_reading_tenant
        TO unique_readings INHERIT ALL FLUSH IMMEDIATE;
      CREATE POSTGRES CLIENT reading_postgres
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          addr = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER copied_output FROM copied_readings
        TO reading_postgres TABLE 'process_open_windows_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.value,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = concat('copied:', input.tenant)
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      CREATE POSTGRES TABLE EMITTER unique_output FROM unique_readings
        TO reading_postgres TABLE 'process_open_windows_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.value,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = concat('unique:', input.tenant)
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      CREATE POSTGRES TABLE EMITTER window_output FROM reading_windows
        TO reading_postgres TABLE 'process_open_windows_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.total,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = concat('window:', input.tenant)
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to the server process with host "readings-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","value":10}
      """
    And http payload is posted to the server process with host "readings-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":100}
      """
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":10,"postgres_action":"unique:alpha"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":100,"postgres_action":"unique:beta"}
      """
    Given client "before-crash" is connected to the server process
    Then within "60s" client "before-crash" sees window "aggregate_readings" hold 2 rows
    When these Plexus commands are executed on the server process
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And the server process receives SIGKILL
    Then the server process is terminated by SIGKILL within "10s" of the last signal
    When the server process is restarted from its existing database
    And the server process eventually accepts http payload with host "readings-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","value":20}
      """
    And http payload is posted to the server process with host "readings-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":200}
      """
    And http payload is posted to the server process with host "readings-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","value":30}
      """
    And http payload is posted to the server process with host "readings-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":300}
      """
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":60,"postgres_action":"window:alpha"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":600,"postgres_action":"window:beta"}
      """
    When the server process receives SIGTERM
    Then the server process exits with status 0

  Scenario: SIGKILL during interleaved traffic preserves only checkpoints durable before the crash
    Given Postgres is running
    And a nervix-server process is started with state snapshot interval "50ms"
    And Postgres table "process_crash_{{test_id}}" exists
    And the server process is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA crash_event (
        user_id I64,
        tenant STRING
      );
      CREATE WIRE JSON SCHEMA crash_event_wire MODE STRICT (
        user_id integer,
        tenant string
      );
      CREATE WIRE JSON CODEC crash_event_codec
        FROM WIRE SCHEMA crash_event_wire
        TO SCHEMA crash_event;
      CREATE SCHEMA crash_tenant (
        tenant STRING
      );
      CREATE PARAMETRIZER by_crash_tenant SCHEMA crash_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY crash_input SCHEMA crash_event PARAMETRIZED BY by_crash_tenant;
      CREATE RELAY crash_unique SCHEMA crash_event PARAMETRIZED BY by_crash_tenant;
      CREATE VHOST crash_edge crash-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT crash_ingress ON crash_edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR crash_ingestor
        FROM crash_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING crash_event_codec
        TO crash_input
          INHERIT ALL
          PARAMETRIZED BY by_crash_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA crash_deduplicator_key (user_id I64);
      CREATE DEDUPLICATOR crash_deduplicator FROM crash_input
        DEDUPLICATE ON SCHEMA crash_deduplicator_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_crash_tenant
        TO crash_unique
          INHERIT ALL
          FLUSH IMMEDIATE;
      CREATE POSTGRES CLIENT crash_postgres
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          addr = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER crash_output FROM crash_unique
        TO crash_postgres TABLE 'process_crash_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.user_id,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = input.tenant
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":101,"tenant":"alpha"}
      """
    And http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":201,"tenant":"beta"}
      """
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":101,"postgres_action":"alpha"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":201,"postgres_action":"beta"}
      """
    When the server process receives SIGTERM
    Then the server process exits with status 0
    And the server process log contains "shutdown terminal-teardown phase finished"

    When the server process is restarted from its existing database
    And the server process eventually accepts http payload with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":101,"tenant":"alpha"}
      """
    And http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":201,"tenant":"beta"}
      """
    And http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":102,"tenant":"alpha"}
      """
    And http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":202,"tenant":"beta"}
      """
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":102,"postgres_action":"alpha"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":202,"postgres_action":"beta"}
      """

    When HTTP load against the server process begins at id 10000 with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":{{load_id}},"tenant":"alpha"}
      {"user_id":{{load_id}},"tenant":"beta"}
      """
    Then the HTTP load admits at least 50 payloads
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":10000,"postgres_action":"alpha"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":10001,"postgres_action":"beta"}
      """
    When the server process receives SIGKILL
    Then the server process is terminated by SIGKILL within "10s" of the last signal
    And the server process log does not contain "shutdown terminal-teardown phase finished"

    When the server process is restarted from its existing database
    And the server process eventually accepts http payload with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":101,"tenant":"alpha"}
      """
    And http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":201,"tenant":"beta"}
      """
    And http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":102,"tenant":"alpha"}
      """
    And http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":202,"tenant":"beta"}
      """
    And http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":103,"tenant":"alpha"}
      """
    And http payload is posted to the server process with host "crash-{{test_id}}.example.com" path "/events"
      """
      {"user_id":203,"tenant":"beta"}
      """
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":103,"postgres_action":"alpha"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":203,"postgres_action":"beta"}
      """
    And the Postgres table contains exactly one row for each of these user ids
      """
      101
      201
      102
      202
      """
    When the server process receives SIGTERM
    Then the server process exits with status 0
    And the server process log contains "shutdown terminal-teardown phase finished"

  # A processor saves the list of its branches one RUNTIME_STATE_SNAPSHOT_INTERVAL after its last
  # save, as that interval stood then, while each branch's window is saved on the interval in
  # force. After the interval falls, acme's window saves the row of acme's returning branch while
  # the list still names the branch acme had before. The node is killed and restores that former
  # branch from the list. It must leave the row to acme's present branch, which continues from it.
  # Beta, which lives throughout, keeps its window.
  @branch_lifetime_restore
  Scenario Outline: A returning branch keeps the window row it saved when a crash leaves an older list of branches on <cluster_size> nodes
    Given Postgres is running
    And a <cluster_size> node nervix-server process cluster is started with state snapshot interval "100ms"
    And Postgres table "returning_window_{{test_id}}" exists
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (tenant STRING, kind STRING, value I64);
      CREATE SCHEMA reading_total (tenant STRING, total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, kind string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA reading_tenant (tenant STRING);
      CREATE PARAMETRIZER by_reading_tenant SCHEMA reading_tenant TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_reading_tenant;
      CREATE RELAY reading_totals SCHEMA reading_total PARAMETRIZED BY by_reading_tenant;
      CREATE VHOST reading_edge returning-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON reading_edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_reading_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR total_readings FROM readings WHERE input.kind = 'reading'
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_reading_tenant
        TO reading_totals
          SET tenant = FIRST(input.tenant), total = SUM(input.value);
      CREATE POSTGRES CLIENT totals_postgres
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          addr = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER total_output FROM reading_totals
        TO totals_postgres TABLE 'returning_window_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.total,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = input.tenant
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to server process node "node-1" with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","kind":"reading","value":1}
      """
    # Which branch is the less recently active decides which one a new key replaces, so each record
    # that changes that order is taken in before the next one arrives.
    And physical time passes for "1s"
    And http payload is posted to server process node "node-1" with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","kind":"reading","value":10}
      """
    # The processor saves the list of acme's and beta's branches, and each branch's window.
    Given client "before-crash" is connected to server process node "node-1"
    Then within "60s" client "before-crash" sees window "total_readings" hold 2 rows
    When these Plexus commands are executed on the server process cluster
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 1h;
      """
    # The save the list had planned on the old interval is done, and its next save is an hour away.
    And physical time passes for "2s"
    # gamma takes the place of acme, the less recently active of the two branches.
    And http payload is posted to server process node "node-1" with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","kind":"reading","value":100}
      """
    And physical time passes for "1s"
    # beta is active again without a row for its window, so gamma is now the less recently active.
    And http payload is posted to server process node "node-1" with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","kind":"touch","value":0}
      """
    And physical time passes for "1s"
    # acme returns in gamma's place, as a new branch whose window takes one row.
    And http payload is posted to server process node "node-1" with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","kind":"reading","value":2}
      """
    And physical time passes for "1s"
    # The windows save at once on the shorter interval. The list keeps its save an hour away.
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 100ms;
      """
    And physical time passes for "3s"
    When all server processes receive SIGKILL
    And all server processes restart from their existing databases
    And server process node "node-1" eventually accepts http payload with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","kind":"reading","value":3}
      """
    And http payload is posted to server process node "node-1" with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","kind":"reading","value":20}
      """
    And http payload is posted to server process node "node-1" with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","kind":"reading","value":4}
      """
    And http payload is posted to server process node "node-1" with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","kind":"reading","value":30}
      """
    And http payload is posted to server process node "node-1" with host "returning-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","kind":"reading","value":5}
      """
    # acme's window holds 2, 3 and 4, beta's 10, 20 and 30. A window that lost acme's row 2 would
    # sum 3, 4 and 5 instead.
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":9,"postgres_action":"acme"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":60,"postgres_action":"beta"}
      """
    And the Postgres table eventually contains exactly 2 rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Four partitions become eight, so beta moves from partition 1 to 5 and lambda from 2 to 6, while
  # gamma stays in 1. Beta's next row makes partition 5 take beta's window from partition 1, and the
  # window saves the row there. Lambda stays silent, so the change is still under way when every node
  # is killed. Each processor partition saves the list of its branches one
  # RUNTIME_STATE_SNAPSHOT_INTERVAL after its last save, as that interval stood then, so no regular
  # save of a list falls between beta's move and the kill. Partition 5 has to return knowing that it
  # took beta over all the same: without its window, beta would lose row 2.
  @claimed_key_restore
  Scenario Outline: A key that moved to a new partition keeps the window row it saved there when every node is killed on <cluster_size> nodes
    Given Postgres is running
    And a <cluster_size> node nervix-server process cluster is started with state snapshot interval "100ms"
    And Postgres table "moved_window_{{test_id}}" exists
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE SCHEMA reading_total (tenant STRING, total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA reading_tenant (tenant STRING);
      CREATE PARAMETRIZER by_reading_tenant SCHEMA reading_tenant TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_reading_tenant;
      CREATE RELAY reading_totals SCHEMA reading_total PARAMETRIZED BY by_reading_tenant;
      CREATE VHOST reading_edge moved-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON reading_edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_reading_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR total_readings FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_reading_tenant
        TO reading_totals
          SET tenant = FIRST(input.tenant), total = SUM(input.value);
      CREATE POSTGRES CLIENT totals_postgres
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          addr = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER total_output FROM reading_totals
        TO totals_postgres TABLE 'moved_window_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.total,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = input.tenant
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to server process node "node-1" with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":1}
      """
    And http payload is posted to server process node "node-1" with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":10}
      """
    And http payload is posted to server process node "node-1" with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"lambda","value":100}
      """
    # Every branch's window is saved, and so are the lists of the four partitions' branches.
    Given client "before-crash" is connected to server process node "node-1"
    Then within "60s" client "before-crash" sees window "total_readings" hold 3 rows
    When these Plexus commands are executed on the server process cluster
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 1h;
      """
    # The saves planned on the old interval are done.
    And physical time passes for "2s"
    And these Plexus commands are executed on the server process cluster
      """
      ALTER PARAMETRIZER by_reading_tenant SET PARTITIONS 8;
      """
    And http payload is posted to server process node "node-1" with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":2}
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_reading_tenant" on the server process cluster reports these moves, whatever their owners
      """
      window_processor total_readings partition 5: held=0 claiming=0 waiting=0 claimed=1
      """
    # The windows save at once on the shorter interval. The lists keep their next save an hour away.
    When these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 100ms;
      """
    And physical time passes for "3s"
    And all server processes receive SIGKILL
    And all server processes restart from their existing databases
    And server process node "node-1" eventually accepts http payload with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":3}
      """
    And http payload is posted to server process node "node-1" with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":20}
      """
    And http payload is posted to server process node "node-1" with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"lambda","value":200}
      """
    And http payload is posted to server process node "node-1" with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":4}
      """
    And http payload is posted to server process node "node-1" with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":30}
      """
    And http payload is posted to server process node "node-1" with host "moved-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"lambda","value":300}
      """
    # Beta's window holds 1, 2 and 3. A window that lost beta's row 2 would sum 1, 3 and 4 instead.
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":60,"postgres_action":"gamma"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":600,"postgres_action":"lambda"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":6,"postgres_action":"beta"}
      """
    And the Postgres table eventually contains exactly 3 rows
    # Every branch that moved is in its new partition, and none is left in the former one.
    And within "90s" DESCRIBE PARAMETRIZER "by_reading_tenant" on the server process cluster reports no partition transition

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Four partitions become eight, so beta moves from partition 1 to 5, while gamma stays in 1. The
  # change is over once beta has moved. Each partition saves the list of its branches one
  # RUNTIME_STATE_SNAPSHOT_INTERVAL after its last save, as that interval stood then, so no regular
  # save of partition 1's list falls between beta's move and the moment every node is killed, and the
  # partition's store still has beta's window as it was before the move. Partition 1 must not return
  # with that window. Four partitions place beta in it again later, and beta has to go on there from
  # the window partition 5 kept, which has beta's row 2.
  @claimed_key_restore
  Scenario Outline: A key that moves away and back keeps its newest window row when every node is killed in between on <cluster_size> nodes
    Given Postgres is running
    And a <cluster_size> node nervix-server process cluster is started with state snapshot interval "100ms"
    And Postgres table "moved_back_window_{{test_id}}" exists
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE SCHEMA reading_total (tenant STRING, total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA reading_tenant (tenant STRING);
      CREATE PARAMETRIZER by_reading_tenant SCHEMA reading_tenant TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_reading_tenant;
      CREATE RELAY reading_totals SCHEMA reading_total PARAMETRIZED BY by_reading_tenant;
      CREATE VHOST reading_edge moved-back-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON reading_edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_reading_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR total_readings FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_reading_tenant
        TO reading_totals
          SET tenant = FIRST(input.tenant), total = SUM(input.value);
      CREATE POSTGRES CLIENT totals_postgres
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          addr = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER total_output FROM reading_totals
        TO totals_postgres TABLE 'moved_back_window_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.total,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = input.tenant
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to server process node "node-1" with host "moved-back-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":1}
      """
    And http payload is posted to server process node "node-1" with host "moved-back-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":10}
      """
    # Both windows are saved, and so is the list of partition 1's branches.
    Given client "before-crash" is connected to server process node "node-1"
    Then within "60s" client "before-crash" sees window "total_readings" hold 2 rows
    When these Plexus commands are executed on the server process cluster
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 1h;
      """
    # The saves planned on the old interval are done.
    And physical time passes for "2s"
    And these Plexus commands are executed on the server process cluster
      """
      ALTER PARAMETRIZER by_reading_tenant SET PARTITIONS 8;
      """
    And http payload is posted to server process node "node-1" with host "moved-back-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":2}
      """
    Then within "90s" DESCRIBE PARAMETRIZER "by_reading_tenant" on the server process cluster reports no partition transition
    # The windows save at once on the shorter interval. The lists keep their next save an hour away.
    When these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 100ms;
      """
    And physical time passes for "3s"
    And all server processes receive SIGKILL
    And all server processes restart from their existing databases
    And server process node "node-1" eventually accepts http payload with host "moved-back-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":20}
      """
    And http payload is posted to server process node "node-1" with host "moved-back-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":30}
      """
    # Partition 1 has restored its branches once gamma's window completes with its row from before.
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":60,"postgres_action":"gamma"}
      """
    When these Plexus commands are executed on the server process cluster
      """
      ALTER PARAMETRIZER by_reading_tenant SET PARTITIONS 4;
      """
    And http payload is posted to server process node "node-1" with host "moved-back-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":3}
      """
    And http payload is posted to server process node "node-1" with host "moved-back-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":4}
      """
    # Beta's window holds 1, 2 and 3. The window from before the first move would sum 1, 3 and 4 instead.
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":6,"postgres_action":"beta"}
      """
    And the Postgres table eventually contains exactly 2 rows
    And within "90s" DESCRIBE PARAMETRIZER "by_reading_tenant" on the server process cluster reports no partition transition

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Four partitions become eight, so beta moves from partition 1 to 5 and lambda from 2 to 6, while
  # gamma stays in 1. One server holds the four former partitions and another one the four new ones.
  # The new partitions of the relay take over both rows by themselves. Beta's next reading makes
  # partition 5 take over beta's window, and lambda's window stays in partition 2 until lambda sends
  # one too, so the change is still under way when the server of the former partitions is killed.
  # Partition 1 has answered by then that it deleted beta's row and window. The new partitions stay
  # up and never ask for that again, so the former ones have to return without what they gave away.
  # A copy that came back would keep the change open for as long as beta keeps sending readings.
  @claimed_key_restore
  Scenario: A partition returns without the keys it gave away when only its server is killed
    Given Postgres is running
    And a 3 node nervix-server process cluster is started with state snapshot interval "100ms"
    And the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "former"
    And a server process cluster node other than placeholders "leader" and "former" is saved as placeholder "new"
    And Postgres table "given_away_window_{{test_id}}" exists
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 2m;
      CORDON NODE {{leader}};
      CORDON NODE {{new}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE SCHEMA reading_total (tenant STRING, total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA reading_tenant (tenant STRING);
      CREATE PARAMETRIZER by_reading_tenant SCHEMA reading_tenant TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_reading_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY reading_totals SCHEMA reading_total PARAMETRIZED BY by_reading_tenant;
      CREATE VHOST reading_edge given-away-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON reading_edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_reading_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR total_readings FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_reading_tenant
        TO reading_totals
          SET tenant = FIRST(input.tenant), total = SUM(input.value);
      CREATE POSTGRES CLIENT totals_postgres
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          addr = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER total_output FROM reading_totals
        TO totals_postgres TABLE 'given_away_window_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.total,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = input.tenant
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      UNCORDON NODE {{new}};
      CORDON NODE {{former}};
      """
    When http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":1}
      """
    And http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":10}
      """
    And http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"lambda","value":100}
      """
    # Every branch's row and window are saved, and so are the lists of the four partitions' branches.
    Given client "before-crash" is connected to server process node "{{leader}}"
    Then within "60s" client "before-crash" sees window "total_readings" hold 3 rows
    When these Plexus commands are executed on the server process cluster
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 1h;
      """
    # The saves planned on the old interval are done.
    And physical time passes for "2s"
    And these Plexus commands are executed on the server process cluster
      """
      ALTER PARAMETRIZER by_reading_tenant SET PARTITIONS 8;
      """
    And http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":2}
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_reading_tenant" on the server process cluster contains
      """
      window_processor total_readings partition 1: owner={{former}} held=0 claiming=0 waiting=0 claimed=0
      window_processor total_readings partition 2: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      window_processor total_readings partition 5: owner={{new}} held=0 claiming=0 waiting=0 claimed=1
      """
    # The lists keep their next save an hour away. Every relay partition saves its rows after this
    # interval, and the former ones then give up the rows the new ones saved. Their own next save is
    # another interval away.
    When these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 15s;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_reading_tenant" on the server process cluster contains
      """
      relay readings partition 1: owner={{former}} held=0 claiming=0 waiting=0 claimed=0
      relay readings partition 2: owner={{former}} held=0 claiming=0 waiting=0 claimed=0
      relay readings partition 5: owner={{new}} held=0 claiming=0 waiting=0 claimed=1
      relay readings partition 6: owner={{new}} held=0 claiming=0 waiting=0 claimed=1
      """
    When server process node "{{former}}" receives SIGKILL
    Then server process node "{{former}}" is terminated by SIGKILL
    When server process node "{{former}}" restarts from its existing database
    # Partition 1 holds nothing that moved, and partition 2 only lambda's window.
    Then within "60s" DESCRIBE PARAMETRIZER "by_reading_tenant" on the server process cluster contains
      """
      window_processor total_readings partition 1: owner={{former}} held=0 claiming=0 waiting=0 claimed=0
      window_processor total_readings partition 2: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      relay readings partition 1: owner={{former}} held=0 claiming=0 waiting=0 claimed=0
      relay readings partition 2: owner={{former}} held=0 claiming=0 waiting=0 claimed=0
      """
    # Lambda's reading moves the last window, while beta's branch stays active.
    When http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":3}
      """
    And http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"lambda","value":200}
      """
    And http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":20}
      """
    And http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":4}
      """
    Then within "90s" DESCRIBE PARAMETRIZER "by_reading_tenant" on the server process cluster reports no partition transition
    When http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"lambda","value":300}
      """
    And http payload is posted to server process node "{{leader}}" with host "given-away-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":30}
      """
    # Every window sums the readings from before the change and those that followed it.
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":6,"postgres_action":"beta"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":600,"postgres_action":"lambda"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":60,"postgres_action":"gamma"}
      """
    And the Postgres table eventually contains exactly 3 rows
