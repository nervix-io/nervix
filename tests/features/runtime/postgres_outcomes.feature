Feature: Postgres answers and table verification
  A Postgres emitter checks its table and the columns it maps once it becomes ready, keeps their
  types, and reads every answer Postgres gives through the SQLSTATE classes it declares: a row the
  table refuses goes to the emitter's error arms, a setup Postgres refuses is shown as misconfigured
  until the operator repairs it, and any other answer is retried.

  Background:
    Given Postgres is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"

  Scenario Outline: A mapped column the table lacks is named as misconfigured until the column exists
    Given a <cluster_size> node nervix cluster is started
    And Postgres table "verified_{{test_id}}" exists
    And Postgres drops column "postgres_action" of the table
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
      CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };
      CREATE POSTGRES TABLE EMITTER checked FROM events TO db TABLE 'verified_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "postgres_user_id" = input.seq, "postgres_now" = NOW() AS STRING, "postgres_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: column 'verified_{{test_id}}.postgres_action' does not exist
      """
    Given client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "held" with rows
      | seq | action |
      | 1   | open   |
    And Postgres adds column "postgres_action" of type "text" to the table
    Then batch "held" completes
    And the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":1,"postgres_action":"open"}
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
    And Postgres table "dropped_{{test_id}}" exists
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
      CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };
      CREATE POSTGRES TABLE EMITTER checked FROM events TO db TABLE 'dropped_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "postgres_user_id" = input.seq, "postgres_now" = NOW() AS STRING, "postgres_action" = input.action }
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
    When Postgres drops the table
    And producer "events" submits batch "held" with rows
      | seq | action |
      | 2   | held   |
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: table 'dropped_{{test_id}}' does not exist
      """
    When Postgres creates the table again
    Then batch "held" completes
    And the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":2,"postgres_action":"held"}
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
    And Postgres table "privileged_{{test_id}}" exists
    And Postgres login role "writer_{{test_id}}" with password "writer" may insert into the table
    And Postgres revokes INSERT on the table from role "writer_{{test_id}}"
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
      CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG {
        'addr' = '{{postgres_addr}}&user=writer_{{test_id}}&password=writer'
      };
      CREATE POSTGRES TABLE EMITTER checked FROM events TO db TABLE 'privileged_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "postgres_user_id" = input.seq, "postgres_now" = NOW() AS STRING, "postgres_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "held" with rows
      | seq | action  |
      | 1   | refused |
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: POSTGRES request failed with SQLSTATE 42501
      """
    When Postgres grants INSERT on the table to role "writer_{{test_id}}"
    Then batch "held" completes
    And the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":1,"postgres_action":"refused"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A login the server refuses is shown as misconfigured until the role can log in
    Given a <cluster_size> node nervix cluster is started
    And Postgres table "login_{{test_id}}" exists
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
      CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG {
        'addr' = '{{postgres_addr}}&user=late_{{test_id}}&password=late'
      };
      CREATE POSTGRES TABLE EMITTER checked FROM events TO db TABLE 'login_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "postgres_user_id" = input.seq, "postgres_now" = NOW() AS STRING, "postgres_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: error returned from database: password authentication failed for user "late_{{test_id}}"
      """
    Given client "publisher" is connected to the leader node
    When Postgres login role "late_{{test_id}}" with password "late" may insert into the table
    And client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "admitted" with rows
      | seq | action   |
      | 1   | admitted |
    Then batch "admitted" completes
    And the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":1,"postgres_action":"admitted"}
      """
    And within "30s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Each write is one statement once the emitter has read its table's columns
    Given a <cluster_size> node nervix cluster is started
    And Postgres table "counted_{{test_id}}" exists
    And Postgres login role "counter_{{test_id}}" with password "counter" may insert into the table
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
      CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG {
        'addr' = '{{postgres_addr}}&user=counter_{{test_id}}&password=counter',
        'pool_test_before_acquire' = 'false'
      };
      CREATE POSTGRES TABLE EMITTER checked FROM events TO db TABLE 'counted_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "postgres_user_id" = input.seq, "postgres_now" = NOW() AS STRING, "postgres_action" = input.action }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING"
    And producer "events" submits batch "first" with rows
      | seq | action |
      | 1   | first  |
    Then batch "first" completes
    When producer "events" submits batch "second" with rows
      | seq | action |
      | 2   | second |
    Then batch "second" completes
    When producer "events" submits batch "third" with rows
      | seq | action |
      | 3   | third  |
    Then batch "third" completes
    And the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":1,"postgres_action":"first"}
      {"postgres_user_id":2,"postgres_action":"second"}
      {"postgres_user_id":3,"postgres_action":"third"}
      """
    And Postgres role "counter_{{test_id}}" has run exactly 4 statements

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A column whose type changes while the emitter writes takes its new type from the next write on
    Given a <cluster_size> node nervix cluster is started
    And Postgres table "retyped_{{test_id}}" exists
    And Postgres adds column "postgres_value" of type "<before>" to the table
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64, action STRING, value <field>);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in
        FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };
      CREATE POSTGRES TABLE EMITTER checked FROM events TO db TABLE 'retyped_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES {
          "postgres_user_id" = input.seq,
          "postgres_now" = NOW() AS STRING,
          "postgres_action" = input.action,
          "postgres_value" = input.value
        }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64, action STRING, value <field>"
    And producer "events" submits batch "earlier" with rows
      | seq | action  | value     |
      | 1   | earlier | <earlier> |
    Then batch "earlier" completes
    When Postgres changes column "postgres_value" of the table to type "<after>"
    And producer "events" submits batch "later" with rows
      | seq | action | value   |
      | 2   | later  | <later> |
    Then batch "later" completes
    And the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":1,"postgres_action":"earlier"}
      {"postgres_user_id":2,"postgres_action":"later"}
      """
    And column "postgres_value" of the Postgres row for user 1 reads "<earlier>"
    And column "postgres_value" of the Postgres row for user 2 reads "<later>"

    Examples:
      | cluster_size | field  | before | after            | earlier | later |
      | 1            | F64    | real   | double precision | 0.5     | 0.1   |
      | 3            | F64    | real   | double precision | 0.5     | 0.1   |
      | 1            | STRING | text   | integer          | 41      | 42    |
      | 3            | STRING | text   | integer          | 41      | 42    |
