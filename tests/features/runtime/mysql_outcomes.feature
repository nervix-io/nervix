Feature: MySQL answers and table verification
  A MySQL emitter prepares its own insert once it becomes ready, which checks its table, the
  columns it maps and the privileges its insert needs without storing anything, and reads every
  answer MySQL gives through the error numbers and SQLSTATE classes it declares: a row the table
  refuses goes to the emitter's error arms, a setup MySQL refuses is shown as misconfigured until
  the operator repairs it, and any other answer is retried. A login the client cannot complete,
  because MySQL asks for an authentication method the client does not use, is a refused setup too.

  Background:
    Given MySQL is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"

  Scenario Outline: A table the emitter writes to is named as misconfigured until it exists
    Given a <cluster_size> node nervix cluster is started
    And MySQL table "missing_{{test_id}}" exists
    And MySQL drops the table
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
      CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };
      CREATE MYSQL TABLE EMITTER checked FROM events TO db TABLE 'missing_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "mysql_user_id" = input.seq, "mysql_now" = NOW() AS STRING, "mysql_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: table 'missing_{{test_id}}' does not exist
      """
    Given client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "held" with rows
      | seq | action |
      | 1   | held   |
    And MySQL creates the table again
    Then batch "held" completes
    And the MySQL table "missing_{{test_id}}" eventually holds exactly these rows
      """
      {"mysql_user_id":1,"mysql_action":"held"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A mapped column the table lacks is named as misconfigured until the column exists
    Given a <cluster_size> node nervix cluster is started
    And MySQL table "columns_{{test_id}}" exists
    And MySQL drops column "mysql_action" of the table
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
      CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };
      CREATE MYSQL TABLE EMITTER checked FROM events TO db TABLE 'columns_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "mysql_user_id" = input.seq, "mysql_now" = NOW() AS STRING, "mysql_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: column 'columns_{{test_id}}.mysql_action' does not exist
      """
    Given client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "held" with rows
      | seq | action |
      | 1   | open   |
    And MySQL adds column "mysql_action" of type "text" to the table
    Then batch "held" completes
    And the MySQL table "columns_{{test_id}}" eventually holds exactly these rows
      """
      {"mysql_user_id":1,"mysql_action":"open"}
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
    And MySQL table "dropped_{{test_id}}" exists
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
      CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };
      CREATE MYSQL TABLE EMITTER checked FROM events TO db TABLE 'dropped_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "mysql_user_id" = input.seq, "mysql_now" = NOW() AS STRING, "mysql_action" = input.action }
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
    When MySQL drops the table
    And producer "events" submits batch "held" with rows
      | seq | action |
      | 2   | held   |
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: table 'dropped_{{test_id}}' does not exist
      """
    When MySQL creates the table again
    Then batch "held" completes
    And the MySQL table "dropped_{{test_id}}" eventually holds exactly these rows
      """
      {"mysql_user_id":2,"mysql_action":"held"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A login MySQL refuses is shown as misconfigured until the account can log in
    Given a <cluster_size> node nervix cluster is started
    And MySQL table "login_{{test_id}}" exists
    And MySQL account "late" with password "earlier" may insert into the table
    And the MySQL address of account "late" with password "late" is saved as placeholder "late_addr"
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
      CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{late_addr}}' };
      CREATE MYSQL TABLE EMITTER checked FROM events TO db TABLE 'login_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "mysql_user_id" = input.seq, "mysql_now" = NOW() AS STRING, "mysql_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: MYSQL refused the connection with error 1045 (28000)
      """
    Given client "publisher" is connected to the leader node
    When MySQL changes the password of account "late" to "late"
    And client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "admitted" with rows
      | seq | action   |
      | 1   | admitted |
    Then batch "admitted" completes
    And the MySQL table "login_{{test_id}}" eventually holds exactly these rows
      """
      {"mysql_user_id":1,"mysql_action":"admitted"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An account that logs in with a method the client cannot use is shown as misconfigured until it uses one the client can
    Given a <cluster_size> node nervix cluster is started
    And MySQL table "method_{{test_id}}" exists
    And MySQL account "legacy" with password "legacy" logging in with "sha256_password" may insert into the table
    And the MySQL address of account "legacy" with password "legacy" is saved as placeholder "legacy_addr"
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
      CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{legacy_addr}}' };
      CREATE MYSQL TABLE EMITTER checked FROM events TO db TABLE 'method_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "mysql_user_id" = input.seq, "mysql_now" = NOW() AS STRING, "mysql_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: MYSQL asked the client to log in with 'sha256_password', which it cannot use
      """
    Given client "publisher" is connected to the leader node
    When MySQL account "legacy" logs in with "caching_sha2_password" and password "legacy"
    And client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "admitted" with rows
      | seq | action   |
      | 1   | admitted |
    Then batch "admitted" completes
    And the MySQL table "method_{{test_id}}" eventually holds exactly these rows
      """
      {"mysql_user_id":1,"mysql_action":"admitted"}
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
    And MySQL table "privileged_{{test_id}}" exists
    And MySQL account "reader" with password "reader" may only read the table
    And the MySQL address of account "reader" with password "reader" is saved as placeholder "reader_addr"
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
      CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{reader_addr}}' };
      CREATE MYSQL TABLE EMITTER checked FROM events TO db TABLE 'privileged_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "mysql_user_id" = input.seq, "mysql_now" = NOW() AS STRING, "mysql_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: access to table 'privileged_{{test_id}}' was refused
      """
    Given client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "held" with rows
      | seq | action  |
      | 1   | refused |
    And MySQL grants INSERT on the table to account "reader"
    Then batch "held" completes
    And the MySQL table "privileged_{{test_id}}" eventually holds exactly these rows
      """
      {"mysql_user_id":1,"mysql_action":"refused"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A duplicate key and an ENUM value the column does not allow reach the error arms and the rest of the batch is stored
    Given a <cluster_size> node nervix cluster is started
    And MySQL table "rejecting_{{test_id}}" with primary key exists
    And MySQL changes column "mysql_action" of the table to type "ENUM('open','close')"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64, action STRING);
      CREATE SCHEMA rejected_event (seq I64, error_code STRING, external_code STRING OPTIONAL);
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge mysql-rejections-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };
      CREATE MYSQL TABLE EMITTER checked FROM events TO db TABLE 'rejecting_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "mysql_user_id" = input.seq, "mysql_now" = NOW() AS STRING, "mysql_action" = input.action }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And http payload is posted to host "mysql-rejections-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"action":"open"}]
      """
    Then the MySQL table "rejecting_{{test_id}}" eventually holds exactly these rows
      """
      {"mysql_user_id":1,"mysql_action":"open"}
      """
    # One insert carries the three rows. MySQL refuses it for the repeated key of the first row, and
    # the emitter inserts each row alone: the first is a duplicate, the second an ENUM value the
    # column does not allow, and the third is stored.
    When http payload is posted to host "mysql-rejections-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"action":"close"},{"seq":2,"action":"zz"},{"seq":3,"action":"open"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1 | "error_code":"refused" | "external_code":"1062 (23000)"
      "seq":2 | "error_code":"refused" | "external_code":"1265 (01000)"
      """
    And the MySQL table "rejecting_{{test_id}}" eventually holds exactly these rows
      """
      {"mysql_user_id":1,"mysql_action":"open"}
      {"mysql_user_id":3,"mysql_action":"open"}
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
