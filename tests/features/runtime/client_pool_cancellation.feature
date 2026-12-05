Feature: Cancelling a shared database pool open
  A writer dropped while opening a pool leaves no claim on it. Once a later writer leaves,
  Nervix can close the pool and release its database connections.

  Scenario Outline: Dropping a writer during startup lets the next writer close its pool on <cluster_size> nodes
    Given Postgres is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Postgres table "cancelled_pool_out_{{test_id}}" exists
    And a stallable endpoint "postgres_pool" stands in front of "postgres_addr"
    When the stallable endpoint "postgres_pool" is paused
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64, action STRING);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE POSTGRES CLIENT postgres_shared POOL SIZE MIN 1 MAX 1 CONFIG {
        'addr' = '{{postgres_pool}}&application_name=nervix_cancelled_{{test_id}}',
        'pool_acquire_timeout_ms' = 120000
      };
      CREATE POSTGRES TABLE EMITTER writer FROM notifications
        TO postgres_shared TABLE 'cancelled_pool_out_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
        VALUES { "postgres_user_id" = input.user_id, "postgres_now" = NOW() AS STRING, "postgres_action" = input.action }
        BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then the stallable endpoint "postgres_pool" eventually accepts 1 connections
    When these Plexus commands are executed
      """
      BEGIN;
      DROP EMITTER writer;
      COMMIT;
      """
    And the stallable endpoint "postgres_pool" resets its connections and each one ends
    And the stallable endpoint "postgres_pool" is resumed
    And these Plexus commands are executed
      """
      BEGIN;
      CREATE POSTGRES TABLE EMITTER writer FROM notifications
        TO postgres_shared TABLE 'cancelled_pool_out_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
        VALUES { "postgres_user_id" = input.user_id, "postgres_now" = NOW() AS STRING, "postgres_action" = input.action }
        BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      COMMIT;
      """
    Then Postgres eventually reports at least 1 connections for application "nervix_cancelled_{{test_id}}"
    When these Plexus commands are executed
      """
      BEGIN;
      DROP EMITTER writer;
      COMMIT;
      """
    Then Postgres eventually reports 0 connections for application "nervix_cancelled_{{test_id}}"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
