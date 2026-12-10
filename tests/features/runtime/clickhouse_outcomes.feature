Feature: ClickHouse answers and table verification
  A ClickHouse emitter checks that its table exists once it becomes ready, names the columns it maps
  in every insert, and reads every answer ClickHouse gives through the exception names it declares:
  a row the table refuses goes to the emitter's error arms, a setup ClickHouse refuses is shown as
  misconfigured until the operator repairs it, and any other answer is retried.

  Background:
    Given ClickHouse is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"

  Scenario Outline: A table that does not exist is named as misconfigured until the operator creates it
    Given a <cluster_size> node nervix cluster is started
    And ClickHouse table "unprovisioned_{{test_id}}" does not exist
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64, action STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in
        FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER checked FROM events TO db TABLE 'unprovisioned_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES { "clickhouse_user_id" = input.seq, "clickhouse_now" = NOW() AS STRING, "clickhouse_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: table 'unprovisioned_{{test_id}}' does not exist
      """
    Given client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "held" with rows
      | seq | action |
      | 1   | held   |
    And ClickHouse creates the table
    Then batch "held" completes
    And the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":1,"clickhouse_action":"held"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A table dropped while the emitter writes is named as misconfigured until it exists again
    Given a <cluster_size> node nervix cluster is started
    And ClickHouse table "dropped_{{test_id}}" exists
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64, action STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in
        FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER checked FROM events TO db TABLE 'dropped_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES { "clickhouse_user_id" = input.seq, "clickhouse_now" = NOW() AS STRING, "clickhouse_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "before" with rows
      | seq | action |
      | 1   | before |
    Then batch "before" completes
    When ClickHouse drops the table
    And producer "events" submits batch "held" with rows
      | seq | action |
      | 2   | held   |
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: table 'dropped_{{test_id}}' does not exist
      """
    When ClickHouse creates the table again
    Then batch "held" completes
    And the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":2,"clickhouse_action":"held"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The insert names every mapped column, so ClickHouse refuses a column its table lacks instead of
  # storing the row without that value.
  Scenario Outline: A mapped column the table lacks is shown as misconfigured until the column exists, and its value is not lost
    Given a <cluster_size> node nervix cluster is started
    And ClickHouse table "unmapped_{{test_id}}" exists
    And ClickHouse drops column "clickhouse_action" of the table
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64, action STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in
        FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER checked FROM events TO db TABLE 'unmapped_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES { "clickhouse_user_id" = input.seq, "clickhouse_now" = NOW() AS STRING, "clickhouse_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "held" with rows
      | seq | action |
      | 1   | kept   |
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: ClickHouse insert request failed with NO_SUCH_COLUMN_IN_TABLE
      """
    When ClickHouse adds column "clickhouse_action" of type "String" to the table
    Then batch "held" completes
    And the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":1,"clickhouse_action":"kept"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An insert refused for a missing privilege is shown as misconfigured until the privilege is granted
    Given a <cluster_size> node nervix cluster is started
    And ClickHouse table "privileged_{{test_id}}" exists
    And ClickHouse user "reader_{{test_id}}" with password "reader" may read the table
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64, action STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in
        FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'reader_{{test_id}}', 'password' = 'reader', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER checked FROM events TO db TABLE 'privileged_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES { "clickhouse_user_id" = input.seq, "clickhouse_now" = NOW() AS STRING, "clickhouse_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "held" with rows
      | seq | action  |
      | 1   | granted |
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: ClickHouse insert request failed with ACCESS_DENIED
      """
    When ClickHouse grants INSERT on the table to user "reader_{{test_id}}"
    Then batch "held" completes
    And the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":1,"clickhouse_action":"granted"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A login ClickHouse refuses is shown as misconfigured until the user can log in
    Given a <cluster_size> node nervix cluster is started
    And ClickHouse table "login_{{test_id}}" exists
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64, action STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in
        FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'late_{{test_id}}', 'password' = 'late', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER checked FROM events TO db TABLE 'login_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES { "clickhouse_user_id" = input.seq, "clickhouse_now" = NOW() AS STRING, "clickhouse_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: access to table 'login_{{test_id}}' was refused: ClickHouse answered AUTHENTICATION_FAILED
      """
    Given client "publisher" is connected to the leader node
    When ClickHouse user "late_{{test_id}}" with password "late" may insert the table
    And client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "admitted" with rows
      | seq | action   |
      | 1   | admitted |
    Then batch "admitted" completes
    And the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":1,"clickhouse_action":"admitted"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # ClickHouse answers a wrong password of its default user as REQUIRED_PASSWORD rather than
  # AUTHENTICATION_FAILED.
  Scenario Outline: A wrong password of the default user is shown as misconfigured
    Given a <cluster_size> node nervix cluster is started
    And ClickHouse table "password_{{test_id}}" exists
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64, action STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'wrong', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER checked FROM events TO db TABLE 'password_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES { "clickhouse_user_id" = input.seq, "clickhouse_now" = NOW() AS STRING, "clickhouse_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: access to table 'password_{{test_id}}' was refused: ClickHouse answered REQUIRED_PASSWORD
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      reconnect backoff: 1s
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: ClickHouse numeric columns require an explicit conversion from text
    Given a <cluster_size> node nervix cluster is started
    And ClickHouse table "numeric_text_{{test_id}}" exists
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (code STRING, action STRING);
      CREATE SCHEMA rejected_event (code STRING, detail STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER checked FROM events TO db TABLE 'numeric_text_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES { "clickhouse_user_id" = input.code, "clickhouse_action" = input.action }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON VALIDATION ERROR SEND TO rejected_events SET code = input.code, detail = error.message
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "code STRING, action STRING"
    And producer "events" submits batch "text" with rows
      | code | action |
      | 41   | text   |
    Then batch "text" completes
    And the ClickHouse table contains exactly the records ""
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "code":"41" | clickhouse_user_id | requires an explicit conversion
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A row refused by a ClickHouse constraint reaches the error arms and the other rows are stored
    Given a <cluster_size> node nervix cluster is started
    And ClickHouse table "checked_{{test_id}}" exists with columns "clickhouse_user_id UInt32, clickhouse_now String, clickhouse_action String, CONSTRAINT allowed_id CHECK clickhouse_user_id != 42"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (code I64, action STRING);
      CREATE SCHEMA rejected_event (
        code I64, error_code STRING, error_operation STRING, external_code STRING OPTIONAL
      );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in
        FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER checked FROM events TO db TABLE 'checked_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES { "clickhouse_user_id" = input.code, "clickhouse_now" = NOW() AS STRING, "clickhouse_action" = input.action }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET code = input.code,
              error_code = error.class,
              error_operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "code I64, action STRING"
    And producer "events" submits batch "mixed" with rows
      | code | action |
      | 41   | first  |
      | 42   | broken |
      | 43   | third  |
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "code":42 | "error_code":"refused" | "error_operation":"publish" | "external_code":"VIOLATED_CONSTRAINT"
      """
    And batch "mixed" completes
    And the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":41,"clickhouse_action":"first"}
      """
    And the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":43,"clickhouse_action":"third"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
