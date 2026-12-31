Feature: Shared database client pools
  A pool belongs to one named client in one domain on one physical node. Every local emitter of
  that client borrows from the same pool, so the declared maximum bounds the node's connections
  rather than each emitter's, and a borrower that cannot be served reports the wait instead of
  looking idle next to a connection it does not hold.

  Background:
    Given Postgres is running
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """

  Scenario: Emitters sharing a client stay within its declared maximum
    Given Postgres table "shared_pool_out_{{test_id}}" exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64, action STRING );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer, action string );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE POSTGRES CLIENT postgres_shared
        POOL SIZE MIN 1 MAX 2
        CONFIG {
          addr = '{{postgres_addr}}&application_name=nervix_shared_{{test_id}}'
        };
      CREATE POSTGRES TABLE EMITTER writer_one FROM notifications
        TO postgres_shared TABLE 'shared_pool_out_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = CAST::< STRING >(NOW()), "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE POSTGRES TABLE EMITTER writer_two FROM notifications
        TO postgres_shared TABLE 'shared_pool_out_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = CAST::< STRING >(NOW()), "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE POSTGRES TABLE EMITTER writer_three FROM notifications
        TO postgres_shared TABLE 'shared_pool_out_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = CAST::< STRING >(NOW()), "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":1,"action":"OPEN"}
      """
    And within "30s" DESCRIBE DOMAIN on node "node-1" contains
      """
      POSTGRES TABLE connection_pool: not measured, 2 connections per client pool, shared client postgres_shared
      """
    And node "node-1" eventually samples in one scrape
      """
      nervix_connector_pool_owners{domain="{{domain}}",physical_node_id="node-1",client="postgres_shared",connector="POSTGRES"} = 1
      nervix_connector_pool_limit{domain="{{domain}}",physical_node_id="node-1",client="postgres_shared",connector="POSTGRES",unit="connections",scope="per_owner"} = 2
      nervix_emitter_buffer_limit{domain="{{domain}}",connector="POSTGRES",buffer="connection_pool"} absent
      """
    When these Plexus commands are executed
      """
      DESCRIBE EMITTER writer_one;
      """
    Then the last command output contains
      """
      POSTGRES TABLE connection_pool: not measured, 2 connections per client pool, shared client postgres_shared, 1 client pool
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":2,"action":"OPEN"}
      """
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":2,"postgres_action":"open"}
      """
    And Postgres never reports more than 2 connections for application "nervix_shared_{{test_id}}"

  @retained_task_handles @emitter_outcomes @postgres_pool_wait
  Scenario: A borrower waiting on a full pool reports the wait and recovers
    Given Postgres table "contended_pool_out_{{test_id}}" exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64, action STRING );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer, action string );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE POSTGRES CLIENT postgres_contended
        POOL SIZE MIN 1 MAX 1
        CONFIG {
          addr = '{{postgres_addr}}&application_name=nervix_contended_{{test_id}}'
        };
      CREATE POSTGRES TABLE EMITTER writer_one FROM notifications
        TO postgres_contended TABLE 'contended_pool_out_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = CAST::< STRING >(NOW()), "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE POSTGRES TABLE EMITTER writer_two FROM notifications
        TO postgres_contended TABLE 'contended_pool_out_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = CAST::< STRING >(NOW()), "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":1,"action":"OPEN"}
      """
    Given the Postgres table is locked against inserts
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":2,"action":"OPEN"}
      """
    Then within "20s" DESCRIBE EMITTER "writer_one" or "writer_two" on the leader node contains
      """
      waiting for a connection from client 'postgres_contended'
      """
    And the last command output emitter is saved as placeholder "waiting_emitter"
    And Postgres never reports more than 1 connections for application "nervix_contended_{{test_id}}"
    When the Postgres table lock is released
    Then the Postgres table eventually contains a row
      """
      {"postgres_user_id":2,"postgres_action":"open"}
      """
    And node "node-1" observability metric "nervix_emitter_pool_waits_total" with labels eventually reaches at least 1
      """
      emitter="{{waiting_emitter}}"
      """
    And node "node-1" observability metric "nervix_emitter_pool_wait_seconds_total" with labels eventually becomes positive
      """
      emitter="{{waiting_emitter}}"
      """

  @retained_task_handles
  Scenario: A pool outlives one user and closes with the last
    Given Postgres table "retired_pool_out_{{test_id}}" exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64, action STRING );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer, action string );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE POSTGRES CLIENT postgres_retired
        POOL SIZE MIN 1 MAX 2
        CONFIG {
          addr = '{{postgres_addr}}&application_name=nervix_retired_{{test_id}}'
        };
      CREATE POSTGRES TABLE EMITTER writer_one FROM notifications
        TO postgres_retired TABLE 'retired_pool_out_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = CAST::< STRING >(NOW()), "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE POSTGRES TABLE EMITTER writer_two FROM notifications
        TO postgres_retired TABLE 'retired_pool_out_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = CAST::< STRING >(NOW()), "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":1,"action":"OPEN"}
      """
    And Postgres eventually reports at least 1 connections for application "nervix_retired_{{test_id}}"
    And Postgres never reports more than 2 connections for application "nervix_retired_{{test_id}}"
    When these Plexus commands are executed
      """
      BEGIN;
      DROP EMITTER writer_two;
      COMMIT;
      """
    Then Postgres eventually reports at least 1 connections for application "nervix_retired_{{test_id}}"
    When these Plexus commands are executed
      """
      BEGIN;
      DROP EMITTER writer_one;
      COMMIT;
      """
    Then Postgres eventually reports 0 connections for application "nervix_retired_{{test_id}}"
